use super::*;
use std::{
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};
fn drive<F: Future>(future: F) -> (F::Output, usize) {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut future = pin!(future);
    let mut polls = 0;
    loop {
        polls += 1;
        assert!(polls < 1024);
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return (result, polls);
        }
    }
}
fn setup() -> (crate::config::ValidatedConfig, MemoryBudgets, CountBudgets) {
    let config = crate::config::BrokerConfig::default().validate().unwrap();
    let memory = MemoryBudgets::new(&config);
    let counts = CountBudgets::new(&config);
    (config, memory, counts)
}
fn clean(memory: &MemoryBudgets, counts: &CountBudgets) {
    for pool in Pool::ALL {
        assert_eq!(memory.pool(pool).used(), Capacity::ZERO, "{pool:?}");
    }
    for count in Count::ALL {
        assert_eq!(counts.budget(count).used(), Capacity::ZERO, "{count:?}");
    }
}
#[test]
fn cooperative_response_initialization_cancel_and_closed_install_refund_exact_custody() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let before = memory.pool(Pool::Response).used();
    {
        let mut future = Box::pin(
            ledger
                .reserve_pending()
                .unwrap()
                .prepare_reply_cooperative(8 * 1024 * 1024, 64),
        );
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        assert!(future.as_mut().poll(&mut cx).is_pending());
        assert!(memory.pool(Pool::Response).used().bytes >= before.bytes + 8 * 1024 * 1024);
        drop(future);
    }
    assert!(ledger.is_closed());
    assert_eq!(memory.pool(Pool::Response).used(), before);
    drop(ledger);
    clean(&memory, &counts);
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let mut future = Box::pin(
        ledger
            .reserve_pending()
            .unwrap()
            .prepare_reply_cooperative(8 * 1024 * 1024, 65),
    );
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(future.as_mut().poll(&mut cx).is_pending());
    ledger.close();
    let (result, polls) = drive(future);
    assert!(polls >= 127);
    assert!(matches!(result, Err(LedgerError::Closed)));
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn cooperative_eight_mib_concurrent_preclaims_finish_without_waiting_for_each_other_and_refund() {
    let (config, memory, counts) = setup();
    let first = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let second = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let a = first
        .reserve_pending()
        .unwrap()
        .prepare_reply_cooperative(8 * 1024 * 1024, 1);
    let b = second
        .reserve_pending()
        .unwrap()
        .prepare_reply_cooperative(8 * 1024 * 1024, 2);
    let mut a = pin!(a);
    let mut b = pin!(b);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(a.as_mut().poll(&mut cx).is_pending());
    assert!(b.as_mut().poll(&mut cx).is_pending());
    let (a, polls_a) = drive(a);
    let (b, polls_b) = drive(b);
    assert!(polls_a >= 127 && polls_b >= 127);
    let a = a.unwrap();
    let b = b.unwrap();
    assert_eq!(
        a.with_response(|bytes| {
            assert!(bytes.iter().all(|b| *b == 0));
            Ok(8)
        })
        .unwrap(),
        8
    );
    assert_eq!(
        b.with_response(|bytes| {
            assert!(bytes.iter().all(|b| *b == 0));
            Ok(8)
        })
        .unwrap(),
        8
    );
    drop((a, b));
    first.close();
    second.close();
    drop((first, second));
    clean(&memory, &counts);
}
#[test]
fn cooperative_preparation_wrong_thread_and_replaced_ordinal_never_install() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let pending = ledger.reserve_pending().unwrap();
    let result = std::thread::spawn(move || drive(pending.prepare_reply_cooperative(131072, 7)).0)
        .join()
        .unwrap();
    assert!(matches!(result, Err(LedgerError::WrongThread)));
    assert!(ledger.is_closed());
    drop(ledger);
    clean(&memory, &counts);
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let pending = ledger.reserve_pending().unwrap();
    let ordinal = pending.ordinal();
    let mut future = Box::pin(pending.prepare_reply_cooperative(131072, 8));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(future.as_mut().poll(&mut cx).is_pending());
    {
        let mut state = lock(&ledger.state);
        state.slot(ordinal).unwrap().ordinal += 1;
    }
    assert!(drive(future).0.is_err());
    assert!(ledger.is_closed());
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn cooperative_duplicate_prepare_cannot_overwrite_an_installed_response() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let pending = ledger.reserve_pending().unwrap();
    // Only this white-box negative can forge duplicate pending custody; the
    // public API moves its unique PendingRequest into preparation.
    let duplicate = PendingRequest {
        state: Some(ledger.state.try_clone().unwrap()),
        ordinal: pending.ordinal(),
    };
    let mut first = Box::pin(pending.prepare_reply_cooperative(131072, 1));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(first.as_mut().poll(&mut cx).is_pending());
    let second = drive(duplicate.prepare_reply_cooperative(8, 2)).0.unwrap();
    assert_eq!(second.correlation(), 2);
    assert!(matches!(drive(first).0, Err(LedgerError::AlreadyCompleted)));
    assert!(second.is_closed()); // Invalid duplicate closes; it never replaces.
    drop((second, ledger));
    clean(&memory, &counts);
}
