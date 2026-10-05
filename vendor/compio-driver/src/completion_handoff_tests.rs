//! Kascada local patch: actual helper completion handoff and disposal-thread checks.
//! These are blocking-fallback tests, not native-ring cancellation qualification.
use crate::{
    AsyncifyPool, BlockingEntry, Dispatchable, DriverType, Extra,
    key::{ErasedKey, FrozenKey},
};
use std::{
    fs::File,
    io::Write,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::Waker,
    thread::ThreadId,
    time::Duration,
};

struct Probe {
    file: File,
    disposals: Arc<Mutex<Vec<ThreadId>>>,
}
impl Drop for Probe {
    fn drop(&mut self) {
        self.disposals
            .lock()
            .unwrap()
            .push(std::thread::current().id());
    }
}
pub(crate) fn check<J: Dispatchable>(
    driver: DriverType,
    disconnected: bool,
    make: impl FnOnce(FrozenKey, flume::Sender<BlockingEntry>, Waker) -> J,
) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "kascada-handoff-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .open(&path)
        .unwrap();
    file.write_all(b"actual helper sync\n").unwrap();
    let owner = std::thread::current().id();
    let disposals = Arc::new(Mutex::new(Vec::new()));
    let runs = Arc::new(AtomicUsize::new(0));
    let probe = Probe {
        file,
        disposals: disposals.clone(),
    };
    let execution = runs.clone();
    let op = crate::op::Asyncify::new(move || {
        execution.fetch_add(1, Ordering::SeqCst);
        let result = probe.file.sync_all().map(|()| 0);
        compio_buf::BufResult(result, probe)
    });
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let proactor = crate::Proactor::builder()
        .driver_type(driver)
        .reuse_thread_pool(pool.clone())
        .build()
        .unwrap();
    let key = ErasedKey::new(op, Extra::new(&proactor.driver), driver);
    let raw = key.as_raw();
    // SAFETY: this sole reference transfers to the actual helper; no alias,
    // borrower or other use touches the operation until that helper joins.
    let frozen = unsafe { key.freeze() };
    let (sender, receiver) = flume::unbounded();
    let receiver = if disconnected {
        drop(receiver);
        None
    } else {
        Some(receiver)
    };
    assert!(
        pool.dispatch(make(frozen, sender, Waker::noop().clone()))
            .is_ok()
    );
    pool.close_and_join().unwrap();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(
        disposals.lock().unwrap().is_empty(),
        "opcode disposed before owner received completion"
    );
    if let Some(receiver) = receiver {
        let completed = receiver.try_recv().unwrap();
        assert!(receiver.try_recv().is_err());
        let entry = completed.into_entry();
        assert!(entry.result.is_ok(), "actual helper filesystem sync failed");
        drop(entry.into_key());
    } else {
        // SAFETY: after the actual pool join and disconnected-send guard Drop,
        // exactly the transferred reference is deliberately retained by the
        // existing FrozenKey foreign-thread policy. Reconstitute it on its owner
        // solely to clean this test up; production has no recovery-from-raw path.
        drop(unsafe { ErasedKey::from_raw(raw) });
    }
    assert_eq!(*disposals.lock().unwrap(), vec![owner]);
    std::fs::remove_file(path).unwrap();
}
