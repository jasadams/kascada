//! Independent public contracts for bounded helper-capacity notifications.
use compio::driver::AsyncifyPool;
use kascada::{
    buffer::OwnedBuffer,
    resources::{Budget, Capacity},
};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};
const WAIT: Duration = Duration::from_secs(3);
#[derive(Default)]
struct Notices(AtomicUsize);
impl Wake for Notices {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn poll<F: Future + Unpin>(future: &mut F, waker: &Waker) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(waker))
}
#[test]
fn fixed_waiter_slots_exhaust_and_dropped_slots_are_reusable() {
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let mut slots = (0..256)
        .map(|_| pool.capacity_waiter().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        pool.capacity_waiter().unwrap_err().kind(),
        std::io::ErrorKind::ResourceBusy
    );
    drop(slots.pop());
    let replacement = pool.capacity_waiter().unwrap();
    assert_eq!(
        pool.capacity_waiter().unwrap_err().kind(),
        std::io::ErrorKind::ResourceBusy
    );
    drop(replacement);
    drop(slots);
    pool.close_and_join().unwrap();
    assert_eq!(
        pool.capacity_waiter().unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
}
#[test]
fn dequeue_between_snapshot_and_wait_registration_cannot_lose_notification() {
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let mut waiter = pool.capacity_waiter().unwrap();
    waiter.reset();
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    pool.dispatch(move || done_tx.send(()).unwrap()).unwrap();
    done_rx.recv_timeout(WAIT).unwrap(); // dequeue/version change already happened
    let notices = Arc::new(Notices::default());
    let waker = Waker::from(notices.clone());
    assert!(matches!(
        poll(&mut waiter.wait(), &waker),
        Poll::Ready(Ok(()))
    ));
    pool.close_and_join().unwrap();
}
#[test]
fn pending_capacity_wait_wakes_on_close_and_returns_explicit_closed_error() {
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let mut waiter = pool.capacity_waiter().unwrap();
    waiter.reset();
    let notices = Arc::new(Notices::default());
    let waker = Waker::from(notices.clone());
    let mut future = waiter.wait();
    assert!(poll(&mut future, &waker).is_pending());
    let closing = pool.clone();
    let join = std::thread::spawn(move || closing.close_and_join().unwrap());
    join.join().unwrap();
    assert!(notices.0.load(Ordering::SeqCst) > 0);
    assert!(
        matches!(poll(&mut future, &waker), Poll::Ready(Err(e)) if e.kind() == std::io::ErrorKind::BrokenPipe)
    );
}
#[test]
fn full_pool_returns_original_owned_job_and_capacity_notification_allows_safe_handoff() {
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let (started_tx, started_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    pool.dispatch(move || {
        started_tx.send(()).unwrap();
        release_rx.recv_timeout(WAIT).unwrap();
    })
    .unwrap();
    started_rx.recv_timeout(WAIT).unwrap();
    let (queued_tx, queued_rx) = mpsc::sync_channel(1);
    pool.dispatch(move || queued_tx.send(()).unwrap()).unwrap();
    let memory = Budget::new(Capacity::new(4096, 4));
    let buffer = OwnedBuffer::try_zeroed(&memory, 32).unwrap();
    let ran = Arc::new(AtomicUsize::new(0));
    let marker = ran.clone();
    let job = move || {
        marker.fetch_add(1, Ordering::SeqCst);
        drop(buffer);
    };
    let mut waiter = pool.capacity_waiter().unwrap();
    waiter.reset();
    let job = pool.dispatch(job).unwrap_err().into_inner();
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    assert!(memory.used().bytes > 0); // rejected job still owns its actual allocation
    let notices = Arc::new(Notices::default());
    let waker = Waker::from(notices.clone());
    let mut future = waiter.wait();
    assert!(poll(&mut future, &waker).is_pending());
    release_tx.send(()).unwrap();
    queued_rx.recv_timeout(WAIT).unwrap();
    assert!(matches!(poll(&mut future, &waker), Poll::Ready(Ok(()))));
    assert!(notices.0.load(Ordering::SeqCst) > 0);
    pool.dispatch(job).unwrap();
    pool.close_and_join().unwrap();
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    assert_eq!(memory.used(), Capacity::ZERO);
}

#[test]
fn panicking_notification_cannot_suppress_later_waiter_or_accepted_job() {
    struct Panics;
    impl Wake for Panics {
        fn wake(self: Arc<Self>) {
            panic!("intentional capacity notification panic");
        }
    }
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let mut first = pool.capacity_waiter().unwrap();
    let mut second = pool.capacity_waiter().unwrap();
    first.reset();
    second.reset();
    let bad = Waker::from(Arc::new(Panics));
    let good_notices = Arc::new(Notices::default());
    let good = Waker::from(good_notices.clone());
    let mut bad_wait = first.wait();
    let mut good_wait = second.wait();
    assert!(poll(&mut bad_wait, &bad).is_pending());
    assert!(poll(&mut good_wait, &good).is_pending());
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    pool.dispatch(move || done_tx.send(()).unwrap()).unwrap();
    done_rx.recv_timeout(WAIT).unwrap();
    assert!(good_notices.0.load(Ordering::SeqCst) > 0);
    assert!(matches!(poll(&mut good_wait, &good), Poll::Ready(Ok(()))));
    assert!(matches!(poll(&mut bad_wait, &bad), Poll::Ready(Ok(()))));
    pool.close_and_join().unwrap();
}
