//! Independent public API checks against the production patched dependency.

use compio::driver::AsyncifyPool;
use std::sync::{Barrier, atomic::AtomicUsize, mpsc};
use std::time::Instant;
use std::{
    sync::Arc,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

#[test]
fn held_worker_full_queue_and_concurrent_close_drain_then_join() {
    let pool = AsyncifyPool::try_new(1, Duration::from_secs(60)).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let count = Arc::new(AtomicUsize::new(0));
    let first = count.clone();
    pool.dispatch(move || {
        started_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(5));
        first.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    started_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    let second = count.clone();
    pool.dispatch(move || {
        second.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    let rejected = count.clone();
    let before = Instant::now();
    let rejected = pool
        .dispatch(move || {
            rejected.fetch_add(100, Ordering::SeqCst);
        })
        .unwrap_err();
    assert!(before.elapsed() < Duration::from_secs(1));
    drop(rejected); // proves refused job was never executed
    let start = Arc::new(Barrier::new(3));
    let (done_tx, done_rx) = mpsc::channel();
    let mut joins = Vec::new();
    for _ in 0..2 {
        let (pool, start, done_tx) = (pool.clone(), start.clone(), done_tx.clone());
        joins.push(std::thread::spawn(move || {
            start.wait();
            let result = pool.close_and_join();
            done_tx.send(result).unwrap();
        }));
    }
    start.wait();
    assert!(done_rx.recv_timeout(Duration::from_millis(30)).is_err());
    release_tx.send(()).unwrap();
    for _ in 0..2 {
        done_rx
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();
    }
    for handle in joins {
        handle.join().unwrap();
    }
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert!(pool.is_closed());
    assert!(pool.dispatch(|| {}).is_err());
    pool.close_and_join().unwrap();
}

#[test]
fn job_panic_is_recorded_without_detaching_or_losing_queued_work() {
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    pool.dispatch(move || {
        started_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(5));
        panic!("deliberate helper job panic");
    })
    .unwrap();
    started_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    pool.dispatch(move || done_tx.send(()).unwrap()).unwrap();
    release_tx.send(()).unwrap();
    assert!(pool.close_and_join().is_err());
    done_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    assert!(pool.close_and_join().is_err()); // cached idempotent outcome
}

#[test]
fn last_external_drop_joins_and_zero_pool_refuses_owned_job() {
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    pool.dispatch(move || done_tx.send(()).unwrap()).unwrap();
    drop(pool);
    done_rx.try_recv().unwrap();
    let disabled = AsyncifyPool::try_new(0, Duration::ZERO).unwrap();
    assert!(
        disabled
            .dispatch(|| panic!("disabled helper executed"))
            .is_err()
    );
    disabled.close_and_join().unwrap();
}

#[test]
fn helper_cannot_join_itself_but_supervisor_can_join_it() {
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let worker_pool = pool.clone();
    pool.dispatch(move || {
        done_tx.send(worker_pool.close_and_join().is_err()).unwrap();
    })
    .unwrap();
    assert!(done_rx.recv_timeout(Duration::from_secs(3)).unwrap());
    pool.close_and_join().unwrap();
}

#[test]
fn saturated_and_closed_blocking_opcodes_complete_without_owner_spin() {
    use compio::{
        BufResult,
        driver::{DriverType, ProactorBuilder, op::Asyncify},
        runtime::Runtime,
    };
    use kascada::{
        buffer::OwnedBuffer,
        resources::{Budget, Capacity},
    };
    let pool = AsyncifyPool::try_new(1, Duration::ZERO).unwrap();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    pool.dispatch(move || {
        started_tx.send(()).unwrap();
        let _ = release_rx.recv_timeout(Duration::from_secs(5));
    })
    .unwrap();
    started_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    let (queued_tx, queued_rx) = mpsc::channel();
    pool.dispatch(move || queued_tx.send(()).unwrap()).unwrap();
    let mut proactor = ProactorBuilder::new();
    proactor
        .driver_type(DriverType::Poll)
        .reuse_thread_pool(pool.clone());
    let runtime = Runtime::builder().with_proactor(proactor).build().unwrap();
    assert_eq!(runtime.driver_type(), DriverType::Poll);
    let ran = Arc::new(AtomicBool::new(false));
    let memory = Budget::new(Capacity::new(4096, 4));
    let buffer = OwnedBuffer::try_zeroed(&memory, 32).unwrap();
    let marker = ran.clone();
    let before = Instant::now();
    let result = runtime.block_on(runtime.submit(Asyncify::new(move || {
        drop(buffer);
        marker.store(true, Ordering::SeqCst);
        BufResult(Ok(0), ())
    })));
    assert_eq!(
        result.0.unwrap_err().kind(),
        std::io::ErrorKind::ResourceBusy
    );
    assert!(before.elapsed() < Duration::from_secs(1));
    assert!(!ran.load(Ordering::SeqCst));
    // Refused opcode still owns its original closure/buffer until caller drops it.
    assert!(memory.used().bytes > 0);
    drop(result.1);
    assert_eq!(memory.used(), Capacity::ZERO);
    let marker = ran.clone();
    let result = runtime.block_on(async {
        runtime
            .spawn_blocking(move || marker.store(true, Ordering::SeqCst))
            .await
    });
    assert!(result.is_err()); // upstream spawn_blocking extracts absent Asyncify data
    assert!(!ran.load(Ordering::SeqCst));
    release_tx.send(()).unwrap();
    pool.close_and_join().unwrap();
    queued_rx.recv_timeout(Duration::from_secs(3)).unwrap();
    let result = runtime.block_on(runtime.submit(Asyncify::new(|| BufResult(Ok(0), ()))));
    assert_eq!(result.0.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
    drop(runtime);
    pool.close_and_join().unwrap();
}
