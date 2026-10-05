use kascada::{
    config::BrokerConfig,
    replies::{ConnectionLedger, LedgerError, ReplyMode, RequestTicket},
    resources::{Capacity, Count, CountBudgets, MemoryBudgets, Pool},
};
fn setup() -> (
    kascada::config::ValidatedConfig,
    MemoryBudgets,
    CountBudgets,
) {
    let config = BrokerConfig::default().validate().unwrap();
    let memory = MemoryBudgets::new(&config);
    let counts = CountBudgets::new(&config);
    (config, memory, counts)
}
fn dispatched(ticket: &RequestTicket) {
    ticket.begin_dispatch().unwrap().finish().unwrap();
}
fn complete(ticket: &RequestTicket) {
    let n = ticket
        .with_response(|bytes| {
            bytes[..4].copy_from_slice(&4i32.to_be_bytes());
            bytes[4..8].copy_from_slice(&ticket.correlation().to_be_bytes());
            Ok(8)
        })
        .unwrap();
    ticket.finish(true, n).unwrap();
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
fn completed_replies_are_ordered_counted_and_correlation_ids_may_repeat() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let first = ledger
        .reserve(ReplyMode::Response { capacity: 8 }, 7)
        .unwrap();
    let second = ledger
        .reserve(ReplyMode::Response { capacity: 8 }, 7)
        .unwrap();
    assert!(matches!(
        second.begin_dispatch(),
        Err(LedgerError::DispatchOutOfOrder)
    ));
    dispatched(&first);
    dispatched(&second);
    complete(&second);
    assert!(ledger.take_ready().unwrap().is_none());
    assert_eq!(ledger.inflight(), 2);
    assert_eq!(counts.budget(Count::Requests).used().items, 2);
    assert!(memory.pool(Pool::Response).used().bytes >= 16);
    complete(&first);
    let mut ready = ledger.take_ready().unwrap().unwrap();
    assert_eq!(ready.ordinal(), 0);
    assert_eq!(ready.correlation(), 7);
    assert!(ledger.take_ready().unwrap().is_none());
    assert_eq!(ledger.inflight(), 2);
    ready.mark_written().unwrap();
    drop(ready);
    let mut ready = ledger.take_ready().unwrap().unwrap();
    assert_eq!(ready.ordinal(), 1);
    ready.mark_written().unwrap();
    drop(ready);
    assert_eq!(ledger.inflight(), 2); // terminal tickets still own their credits
    drop(first);
    drop(second);
    assert_eq!(ledger.inflight(), 0);
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn pending_requests_count_before_reply_or_body_and_local_cap_includes_writes() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let mut pending = Vec::new();
    for _ in 0..4 {
        pending.push(ledger.reserve_pending().unwrap());
    }
    assert_eq!(counts.budget(Count::Requests).used().items, 4);
    assert_eq!(memory.pool(Pool::Response).used(), Capacity::ZERO);
    let before = memory.pool(Pool::Ingress).used();
    assert!(matches!(
        ledger.reserve_pending(),
        Err(LedgerError::Reservation(_))
    ));
    assert_eq!(memory.pool(Pool::Ingress).used(), before);
    drop(pending);
    assert!(ledger.is_closed());
    assert_eq!(ledger.inflight(), 0);
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn shared_global_request_limit_rolls_back_without_ordinal_consumption() {
    let mut raw = BrokerConfig::default();
    raw.limits.requests = 2;
    raw.limits.requests_per_connection = 2;
    let config = raw.validate().unwrap();
    let memory = MemoryBudgets::new(&config);
    let counts = CountBudgets::new(&config);
    let left = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let right = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let one = left.reserve_pending().unwrap();
    let two = right.reserve_pending().unwrap();
    let before = memory.pool(Pool::Ingress).used();
    assert!(right.reserve_pending().is_err());
    assert_eq!(memory.pool(Pool::Ingress).used(), before);
    drop(one);
    let next = right.reserve_pending().unwrap();
    assert_eq!(next.ordinal(), 1);
    drop(next);
    drop(two);
    drop(left);
    drop(right);
    clean(&memory, &counts);
}
#[test]
fn no_response_slots_skip_only_after_success_and_errors_close() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let skipped = ledger.reserve(ReplyMode::NoResponse, 1).unwrap();
    let response = ledger
        .reserve(ReplyMode::Response { capacity: 8 }, 2)
        .unwrap();
    dispatched(&skipped);
    dispatched(&response);
    complete(&response);
    assert!(ledger.take_ready().unwrap().is_none());
    skipped.finish(true, 0).unwrap();
    let mut ready = ledger.take_ready().unwrap().unwrap();
    assert_eq!(ready.ordinal(), 1);
    ready.mark_written().unwrap();
    drop(ready);
    drop(skipped);
    drop(response);
    drop(ledger);
    clean(&memory, &counts);
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let error = ledger.reserve(ReplyMode::NoResponse, 1).unwrap();
    dispatched(&error);
    assert!(matches!(
        error.finish(false, 0),
        Err(LedgerError::NoResponseFailure)
    ));
    assert!(ledger.is_closed());
    assert!(matches!(error.finish(true, 0), Err(LedgerError::Closed)));
    drop(error);
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn dropped_write_closes_and_preserves_its_credits_until_actual_terminal_drop() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let ticket = ledger
        .reserve(ReplyMode::Response { capacity: 8 }, 3)
        .unwrap();
    dispatched(&ticket);
    complete(&ticket);
    let ready = ledger.take_ready().unwrap().unwrap();
    ledger.close();
    drop(ticket);
    drop(ledger);
    assert!(ready.is_closed());
    assert_eq!(counts.budget(Count::Requests).used().items, 1);
    assert_eq!(counts.budget(Count::Connections).used().items, 1);
    assert!(memory.pool(Pool::Response).used().bytes > 0);
    drop(ready);
    clean(&memory, &counts);
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let ticket = ledger
        .reserve(ReplyMode::Response { capacity: 8 }, 3)
        .unwrap();
    dispatched(&ticket);
    complete(&ticket);
    drop(ledger.take_ready().unwrap().unwrap());
    // Leaf failure must invalidate all later admission/extraction, even before
    // callers explicitly ask is_closed().
    assert!(matches!(ledger.reserve_pending(), Err(LedgerError::Closed)));
    assert!(matches!(ledger.take_ready(), Err(LedgerError::Closed)));
    assert!(ledger.is_closed());
    drop(ticket);
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn abandoned_dispatch_and_incomplete_ticket_fail_closed() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let ticket = ledger.reserve(ReplyMode::NoResponse, 1).unwrap();
    drop(ticket.begin_dispatch().unwrap());
    assert!(ledger.is_closed());
    drop(ticket);
    drop(ledger);
    clean(&memory, &counts);
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    drop(ledger.reserve(ReplyMode::NoResponse, 1).unwrap());
    assert!(ledger.is_closed());
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn only_connection_owner_dispatches_and_encodes_but_completion_ticket_is_send() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let ticket = ledger
        .reserve(ReplyMode::Response { capacity: 8 }, 1)
        .unwrap();
    let ticket = std::thread::spawn(move || {
        assert!(matches!(
            ticket.begin_dispatch(),
            Err(LedgerError::WrongThread)
        ));
        assert!(matches!(
            ticket.with_response(|_| Ok(8)),
            Err(LedgerError::WrongThread)
        ));
        ticket
    })
    .join()
    .unwrap();
    dispatched(&ticket);
    complete(&ticket);
    let mut ready = ledger.take_ready().unwrap().unwrap();
    ready.mark_written().unwrap();
    drop(ready);
    drop(ticket);
    drop(ledger);
    clean(&memory, &counts);
}
#[test]
fn failed_construction_and_impossible_wire_capacity_release_all_credits() {
    let (config, memory, counts) = setup();
    for capacity in [7, config.raw().limits.response_bytes as usize + 1] {
        let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
        assert!(ledger.reserve(ReplyMode::Response { capacity }, 0).is_err());
        assert!(ledger.is_closed());
        drop(ledger);
        clean(&memory, &counts);
    }
    let mut raw = BrokerConfig::default();
    raw.limits.requests = 1;
    raw.limits.requests_per_connection = 1;
    raw.pools[Pool::Ingress.index()].items = 1;
    let config = raw.validate().unwrap();
    let memory = MemoryBudgets::new(&config);
    let counts = CountBudgets::new(&config);
    assert!(ConnectionLedger::new(&memory, &counts, &config).is_err());
    clean(&memory, &counts);
}

#[test]
fn canceled_accepted_ticket_retains_request_credit_until_real_terminal_drop() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let ticket = ledger
        .reserve(ReplyMode::Response { capacity: 8 }, 1)
        .unwrap();
    dispatched(&ticket);
    ticket.close();
    assert!(ledger.is_closed());
    assert!(matches!(ticket.finish(true, 8), Err(LedgerError::Closed)));
    assert_eq!(counts.budget(Count::Requests).used().items, 1);
    drop(ledger);
    assert_eq!(counts.budget(Count::Requests).used().items, 1);
    drop(ticket);
    clean(&memory, &counts);
}
#[test]
fn wrong_thread_dispatch_guard_finish_fails_closed() {
    let (config, memory, counts) = setup();
    let ledger = ConnectionLedger::new(&memory, &counts, &config).unwrap();
    let ticket = ledger.reserve(ReplyMode::NoResponse, 1).unwrap();
    let guard = ticket.begin_dispatch().unwrap();
    assert!(
        std::thread::spawn(move || matches!(guard.finish(), Err(LedgerError::WrongThread)))
            .join()
            .unwrap()
    );
    assert!(ledger.is_closed());
    drop(ticket);
    drop(ledger);
    clean(&memory, &counts);
}
