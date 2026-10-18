use super::*;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Wake, Waker},
};
struct Signal(AtomicUsize);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn inactive_user_entries_have_bounded_scan_to_a_late_coordinator_lane() {
    use crate::storage::creation::tests::{Fixture, check};
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, _io, _root, owner, intent| async move {
            let mut entries = Vec::new();
            for _ in 0..128 {
                entries.push(Entry {
                    _route: Partitions::new(&ctx).map_err(error)?,
                    partition: owner.identity().partition,
                    binding: owner.binding().clone(),
                    identity: owner.identity(),
                    boot: 1,
                    prepared: None,
                    handle: None,
                    coordinator_jobs: [None, None],
                    validation_gate: None,
                });
            }
            let completed = Arc::new(AtomicUsize::new(0));
            let observed = completed.clone();
            entries[127].coordinator_jobs[1] = Some(Box::pin(async move {
                observed.fetch_add(1, Ordering::SeqCst);
            }));
            let signal = Arc::new(Signal(AtomicUsize::new(0)));
            let waker = Waker::from(signal.clone());
            let mut cx = Context::from_waker(&waker);
            let wake = JobWake::new(ctx.memory().pool(Pool::Native))?;
            let child = Waker::from(wake.clone());
            let mut next = 0;
            let mut left = 0;
            let mut ready_control_turns = 0;
            loop {
                let before = if left == 0 { 256 } else { left };
                let result = poll_job(&mut entries, &mut next, &mut left, &wake, &child, &mut cx);
                assert!(before - left <= 32, "bounded inactive scanning");
                ready_control_turns += 1;
                if result.is_ready() {
                    break;
                }
                assert!(ready_control_turns < 9);
            }
            assert_eq!(ready_control_turns, 8);
            assert_eq!(completed.load(Ordering::SeqCst), 1);
            assert!(signal.0.load(Ordering::SeqCst) >= 7);
            drop((entries, intent, owner));
            Ok(())
        },
    );
}

#[test]
fn production_selection_services_jobs_before_always_ready_control_and_data() {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    for data_first in [false, true] {
        let mut control = std::pin::pin!(std::future::ready(Ok(None)));
        let mut data = std::pin::pin!(std::future::ready(None));
        let mut polled = false;
        let next = select_work(
            &mut cx,
            data_first,
            |_| {
                polled = true;
                std::task::Poll::Ready(())
            },
            control.as_mut(),
            data.as_mut(),
        );
        assert!(
            polled,
            "actual production selector must service jobs despite both ready ingress lanes"
        );
        assert!(matches!(next, std::task::Poll::Ready(Ok(Next::Job))));
    }
}

struct Coalesced(std::sync::atomic::AtomicBool);
impl Wake for Coalesced {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[test]
fn production_selector_preserves_coalesced_child_wakes_and_quiesces_parked_lanes() {
    use crate::storage::creation::tests::{Fixture, check};
    let files = Fixture::new();
    check(
        &files.0,
        1,
        7,
        1,
        |ctx, _io, _root, owner, intent| async move {
            let mut entries = Vec::new();
            for _ in 0..40 {
                entries.push(Entry {
                    _route: Partitions::new(&ctx).map_err(error)?,
                    partition: owner.identity().partition,
                    binding: owner.binding().clone(),
                    identity: owner.identity(),
                    boot: 1,
                    prepared: None,
                    handle: None,
                    coordinator_jobs: [None, None],
                    validation_gate: None,
                });
            }
            let budget = crate::resources::Budget::new(Capacity::new(4096, 1));
            let wake = JobWake::new(&budget)?;
            let child = Waker::from(wake.clone());
            let signal = Arc::new(Coalesced(std::sync::atomic::AtomicBool::new(true)));
            let parent = Waker::from(signal.clone());
            let mut cx = Context::from_waker(&parent);
            let count = Arc::new(AtomicUsize::new(0));
            for slot in [0, 39] {
                let count = count.clone();
                entries[slot].coordinator_jobs[0] = Some(Box::pin(async move {
                    for _ in 0..5 {
                        count.fetch_add(1, Ordering::SeqCst);
                        crate::protocol::coordinator::turn().await;
                    }
                }));
            }
            let parked = Arc::new(std::sync::Mutex::new(None::<Waker>));
            let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let observed = parked.clone();
            let release = released.clone();
            entries[20].coordinator_jobs[1] = Some(Box::pin(std::future::poll_fn(move |cx| {
                if release.load(Ordering::Acquire) {
                    return std::task::Poll::Ready(());
                }
                *observed.lock().unwrap() = Some(cx.waker().clone());
                std::task::Poll::Pending
            })));
            let mut next = 0;
            let mut left = 0;
            let mut polls = 0;
            let mut installed = false;
            // Drive ONLY queued, coalesced wakes, as the real executor does.
            while signal.0.swap(false, Ordering::SeqCst) {
                polls += 1;
                assert!(polls < 100, "parked lane must quiesce");
                let before = count.load(Ordering::SeqCst);
                let mut control = std::pin::pin!(std::future::pending());
                let mut data = std::pin::pin!(std::future::pending());
                let _ = select_work(
                    &mut cx,
                    false,
                    |cx| poll_job(&mut entries, &mut next, &mut left, &wake, &child, cx),
                    control.as_mut(),
                    data.as_mut(),
                );
                assert!(count.load(Ordering::SeqCst) - before <= 1);
                if !installed && next > 32 && left != 0 {
                    let count = count.clone();
                    entries[0].coordinator_jobs[1] = Some(Box::pin(async move {
                        count.fetch_add(1, Ordering::SeqCst);
                    }));
                    wake.signal();
                    installed = true;
                }
            }
            assert!(installed, "admit behind an unfinished registration cursor");
            assert_eq!(
                count.load(Ordering::SeqCst),
                11,
                "empty tail cannot consume child progress"
            );
            assert!(entries[0].coordinator_jobs[0].is_none());
            assert!(entries[39].coordinator_jobs[0].is_none());
            assert!(entries[20].coordinator_jobs[1].is_some());
            assert_eq!(left, 0);
            // Unrelated ready ingress must not restart a clean parked sweep.
            let mut control = std::pin::pin!(std::future::ready(Ok(None)));
            let mut data = std::pin::pin!(std::future::ready(None));
            assert!(matches!(
                select_work(
                    &mut cx,
                    true,
                    |cx| poll_job(&mut entries, &mut next, &mut left, &wake, &child, cx),
                    control.as_mut(),
                    data.as_mut()
                ),
                std::task::Poll::Ready(Ok(Next::Data(None)))
            ));
            assert!(!signal.0.load(Ordering::SeqCst));
            // A retained cross-thread-capable child Waker resumes the parked lane.
            released.store(true, Ordering::Release);
            let retained = parked.lock().unwrap().take().unwrap();
            retained.wake_by_ref();
            // Installation behind the cursor shares the same dirty admission signal.
            let count2 = count.clone();
            entries[0].coordinator_jobs[1] = Some(Box::pin(async move {
                count2.fetch_add(1, Ordering::SeqCst);
            }));
            wake.signal();
            while signal.0.swap(false, Ordering::SeqCst) {
                polls += 1;
                assert!(polls < 120);
                let _ = poll_job(&mut entries, &mut next, &mut left, &wake, &child, &mut cx);
            }
            assert_eq!(count.load(Ordering::SeqCst), 12);
            assert!(
                entries
                    .iter()
                    .all(|e| e.coordinator_jobs.iter().all(Option::is_none))
            );
            wake.detach();
            drop((entries, child, wake));
            assert_ne!(budget.used().bytes, 0, "late alias retains paid control");
            retained.wake_by_ref();
            assert!(
                !signal.0.load(Ordering::SeqCst),
                "detached late wake cannot acquire new parent"
            );
            drop(retained);
            assert_eq!(budget.used(), Capacity::ZERO);
            drop((intent, owner));
            Ok(())
        },
    );
}
