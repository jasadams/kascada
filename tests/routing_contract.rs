//! Real owner/executor routing checks, with diagnostic futures and no broker storage.
use kascada::{
    buffer::OwnedBuffer,
    config::BrokerConfig,
    identity::{AssignmentGeneration, ClusterId, ConfigVersion, LeaderEpoch, PartitionId, TopicId},
    replies::{ConnectionLedger, ReplyMode},
    resources::{Capacity, Count, Pool},
    routing::{
        Binding, Destination, Dispatch, NoAdmission, Outcome, Partitions, SendError, Sender,
        mailbox,
    },
    runtime::{Foundation, ShardContext, WorkerError},
    worker_config::{
        CpuEnvironment, CpuPolicy, DriverMode, QuotaDiscovery, StartupPolicy, ValidatedWorkers,
        WorkerOptions, apply_current_affinity,
    },
};
use std::{
    future::{Future, poll_fn},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};
const WAIT: Duration = Duration::from_secs(5);
fn test_driver() -> DriverMode {
    match std::env::var("KASCADA_TEST_DRIVER").as_deref() {
        Ok("native") => DriverMode::Native,
        Ok("polling") | Err(_) => DriverMode::Polling,
        Ok(other) => panic!("invalid KASCADA_TEST_DRIVER {other}"),
    }
}
fn workers() -> ValidatedWorkers {
    let config = BrokerConfig {
        shards: 2,
        ..Default::default()
    }
    .validate()
    .unwrap();
    WorkerOptions {
        driver: test_driver(),
        startup_policy: StartupPolicy::Fail,
        affinity: None,
        cpu_policy: CpuPolicy::AllowSharing,
    }
    .validate(
        &config,
        CpuEnvironment {
            allowed_cpus: apply_current_affinity(None).unwrap(),
            visible_quotas: vec![],
            quota_discovery: QuotaDiscovery::VisibleHierarchy,
            provenance: "actual affinity, injected unlimited quota; routing contract only".into(),
        },
    )
    .unwrap()
}
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn binding(ctx: &ShardContext) -> Binding {
    Binding {
        partition: PartitionId::new(
            ClusterId::new(1).unwrap(),
            TopicId::new(1).unwrap(),
            ctx.shard() as i32,
        )
        .unwrap(),
        owner: ctx.token(),
        assignment: AssignmentGeneration::new(1).unwrap(),
        config: ConfigVersion::new(1).unwrap(),
        epoch: LeaderEpoch::new(0).unwrap(),
    }
}
fn frame(ctx: &ShardContext, value: u8) -> kascada::buffer::SharedBuffer {
    let mut body = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 1).unwrap();
    body.as_mut_slice()[0] = value;
    body.try_share(ctx.memory().pool(Pool::Ingress)).unwrap()
}
async fn wait_until(mut check: impl FnMut() -> bool) -> Result<(), WorkerError> {
    let until = Instant::now() + WAIT;
    while !check() {
        if Instant::now() >= until {
            return Err(error("fixture deadline"));
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}

/// Only retry a refused handoff while Dispatch still owns the original envelope.
/// A successful send ends retries; an accepted operation is never resubmitted.
async fn send_original<const N: usize, const Q: usize>(
    dispatch: &mut Dispatch<N>,
    index: usize,
    sender: &Sender<N, Q>,
) -> Result<u64, WorkerError> {
    let deadline = Instant::now() + WAIT;
    let mut busy = 0;
    loop {
        match dispatch.send(index, sender) {
            Ok(()) => return Ok(busy),
            Err(SendError::NoAdmission(NoAdmission::Busy)) if Instant::now() < deadline => {
                busy += 1;
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(error) => return Err(WorkerError(format!("original routing handoff: {error:?}"))),
        }
    }
}

#[test]
fn two_owners_prepare_in_order_finish_independently_and_keep_cancelled_accepted_work() {
    let endpoint = Arc::new(Mutex::new(None::<(Binding, Sender<2, 4>)>));
    let release = Arc::new(AtomicBool::new(false));
    let trace = Arc::new(Mutex::new(Vec::<(usize, u8)>::new()));
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let (endpoint, release, trace, tx) =
            (endpoint.clone(), release.clone(), trace.clone(), tx.clone());
        async move {
            let (sender, mut receiver) = mailbox::<2, 4>(&ctx).map_err(error)?;
            let own = binding(&ctx);
            let mut partitions = Partitions::<1>::new(&ctx).map_err(error)?;
            partitions.insert(&ctx, own.clone()).map_err(error)?;
            if ctx.shard() == 1 {
                *endpoint.lock().unwrap() = Some((own, sender));
                for _ in 0..2 {
                    let (trace, release) = (trace.clone(), release.clone());
                    let mut stop = Box::pin(ctx.stop()?);
                    let mut processing =
                        Box::pin(
                            partitions.process_one(&ctx, &mut receiver, move |id, data| {
                                let value = data[0];
                                trace.lock().unwrap().push((id.index() as usize, value));
                                async move {
                                    if value == 1 {
                                        wait_until(|| release.load(Ordering::Acquire))
                                            .await
                                            .map_err(|_| -1)?;
                                    }
                                    Ok(value as u64)
                                }
                            }),
                        );
                    let received = poll_fn(|cx| {
                        if stop.as_mut().poll(cx).is_ready() {
                            return std::task::Poll::Ready(Ok(false));
                        }
                        processing.as_mut().poll(cx)
                    })
                    .await?;
                    if !received {
                        return Ok(());
                    }
                }
                ctx.stop()?.await;
                return Ok(());
            }
            wait_until(|| endpoint.lock().unwrap().is_some()).await?;
            let (peer, peer_sender) = endpoint.lock().unwrap().take().unwrap();
            {
                let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config())
                    .map_err(error)?;
                let mut wrong = own.clone();
                wrong.owner = peer.owner.clone();
                let (mut rejected, receipt) = Dispatch::new(
                    ledger.reserve(ReplyMode::NoResponse, 99).unwrap(),
                    &ctx,
                    frame(&ctx, 0),
                    [
                        Destination {
                            binding: wrong,
                            range: 0..1,
                            operation_bytes: 1,
                        },
                        Destination {
                            binding: peer.clone(),
                            range: 0..1,
                            operation_bytes: 1,
                        },
                    ],
                    Instant::now() + WAIT,
                )
                .map_err(error)?;
                rejected.send(0, &sender).map_err(error)?;
                assert!(rejected.reject(1, NoAdmission::Busy));
                rejected.finish().map_err(error)?;
                partitions
                    .process_one(&ctx, &mut receiver, |_, _| forbidden_handler())
                    .await?;
                assert_eq!(
                    receipt.outcomes(),
                    [
                        Some(Outcome::Rejected(NoAdmission::StaleBinding)),
                        Some(Outcome::Rejected(NoAdmission::Busy))
                    ]
                );
                drop(receipt.take_ticket());
                drop(receipt);
            }
            let ledger =
                ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
            let ticket1 = ledger.reserve(ReplyMode::NoResponse, 10).map_err(error)?;
            let (mut first, receipt1) = Dispatch::new(
                ticket1,
                &ctx,
                frame(&ctx, 1),
                [
                    Destination {
                        binding: own.clone(),
                        range: 0..1,
                        operation_bytes: 1,
                    },
                    Destination {
                        binding: peer.clone(),
                        range: 0..1,
                        operation_bytes: 1,
                    },
                ],
                Instant::now() + WAIT,
            )
            .map_err(error)?;
            first.send(0, &sender).map_err(error)?;
            send_original(&mut first, 1, &peer_sender).await?;
            first.finish().map_err(error)?;
            let ticket2 = ledger.reserve(ReplyMode::NoResponse, 11).map_err(error)?;
            let (mut second, receipt2) = Dispatch::new(
                ticket2,
                &ctx,
                frame(&ctx, 2),
                [
                    Destination {
                        binding: own,
                        range: 0..1,
                        operation_bytes: 1,
                    },
                    Destination {
                        binding: peer,
                        range: 0..1,
                        operation_bytes: 1,
                    },
                ],
                Instant::now() + WAIT,
            )
            .map_err(error)?;
            second.send(0, &sender).map_err(error)?;
            send_original(&mut second, 1, &peer_sender).await?;
            second.finish().map_err(error)?;
            for _ in 0..2 {
                let (trace, release) = (trace.clone(), release.clone());
                partitions
                    .process_one(&ctx, &mut receiver, move |id, data| {
                        let value = data[0];
                        trace.lock().unwrap().push((id.index() as usize, value));
                        async move {
                            if value == 1 {
                                wait_until(|| release.load(Ordering::Acquire))
                                    .await
                                    .map_err(|_| -1)?;
                            }
                            Ok(value as u64)
                        }
                    })
                    .await?;
            }
            wait_until(|| receipt2.is_complete() && trace.lock().unwrap().len() == 4).await?;
            assert_eq!(receipt2.outcomes(), [Some(Outcome::Completed(2)); 2]);
            assert!(!receipt1.is_complete());
            assert!(receipt1.take_ticket().is_none());
            assert_eq!(ctx.counts().budget(Count::Operations).used().items, 4);
            for owner in 0..2 {
                assert_eq!(
                    trace
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|(o, _)| *o == owner)
                        .map(|(_, v)| *v)
                        .collect::<Vec<_>>(),
                    vec![1, 2]
                );
            }
            receipt1.cancel();
            assert!(ledger.is_closed());
            // Accepted work and whole-frame backing survive response-interest loss.
            assert_eq!(ctx.counts().budget(Count::Requests).used().items, 2);
            assert_eq!(ctx.counts().budget(Count::Operations).used().items, 4);
            assert!(ctx.memory().pool(Pool::Ingress).used().bytes > 0);
            release.store(true, Ordering::Release);
            wait_until(|| receipt1.is_complete()).await?;
            assert_eq!(receipt1.outcomes(), [Some(Outcome::Completed(1)); 2]);
            drop(receipt1.take_ticket());
            drop(receipt2.take_ticket());
            drop(receipt1);
            drop(receipt2);
            assert_eq!(ctx.counts().budget(Count::Requests).used(), Capacity::ZERO);
            tx.try_send(()).map_err(error)?;
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let done = rx.recv_timeout(WAIT);
    let drained = foundation.drain(WAIT).unwrap();
    assert!(
        drained
            .owners
            .iter()
            .all(|owner| owner.driver == test_driver())
    );
    assert!(drained.failure.is_none(), "{:?}", drained.failure);
    done.unwrap();
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.counts().budget(Count::Partitions).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.memory().pool(Pool::Ingress).used(),
        Capacity::ZERO
    );
}

fn forbidden_handler() -> std::future::Ready<Result<u64, i32>> {
    panic!("rejected operation reached preparation")
}

fn on_owner<F, Fut>(check: F)
where
    F: Fn(ShardContext) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(), WorkerError>> + 'static,
{
    let check = Arc::new(check);
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let (check, tx) = (check.clone(), tx.clone());
        async move {
            if ctx.shard() == 0 {
                check(ctx.clone()).await?;
                tx.try_send(()).map_err(error)?;
            }
            ctx.stop()?.await;
            Ok(())
        }
    })
    .unwrap();
    let result = rx.recv_timeout(WAIT);
    let drain = foundation.drain(WAIT).unwrap();
    assert!(
        drain
            .owners
            .iter()
            .all(|owner| owner.driver == test_driver())
    );
    result.unwrap();
    assert!(drain.failure.is_none(), "{:?}", drain.failure);
    for pool in [Pool::Ingress, Pool::Native, Pool::Response] {
        assert_eq!(foundation.memory().pool(pool).used(), Capacity::ZERO);
    }
    for count in [
        Count::Operations,
        Count::Requests,
        Count::Partitions,
        Count::Connections,
    ] {
        assert_eq!(foundation.counts().budget(count).used(), Capacity::ZERO);
    }
}

#[test]
fn bounded_mailbox_returns_no_admission_without_losing_the_envelope() {
    on_owner(|ctx| async move {
        let (sender, mut receiver) = mailbox::<1, 1>(&ctx).map_err(error)?;
        let ledger =
            ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
        let own = binding(&ctx);
        let make = |value| {
            Dispatch::new(
                ledger.reserve(ReplyMode::NoResponse, value).unwrap(),
                &ctx,
                frame(&ctx, value as u8),
                [Destination {
                    binding: own.clone(),
                    range: 0..1,
                    operation_bytes: 1,
                }],
                Instant::now() + WAIT,
            )
            .unwrap()
        };
        let (mut first, r1) = make(1);
        first.send(0, &sender).map_err(error)?;
        assert_eq!(
            first.send(0, &sender),
            Err(kascada::routing::SendError::AlreadySettled)
        );
        first.finish().map_err(error)?;
        let (mut second, r2) = make(2);
        assert_eq!(
            second.send(0, &sender),
            Err(kascada::routing::SendError::NoAdmission(NoAdmission::Busy))
        );
        assert!(!r2.is_complete());
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            Capacity::ZERO
        );
        receiver.close();
        assert_eq!(
            r1.outcomes(),
            [Some(Outcome::Rejected(NoAdmission::Closed))]
        );
        // Refused second envelope is still caller-owned and may settle explicitly.
        assert!(second.reject(0, NoAdmission::Busy));
        second.finish().map_err(error)?;
        assert_eq!(r2.outcomes(), [Some(Outcome::Rejected(NoAdmission::Busy))]);
        assert_eq!(ctx.counts().budget(Count::Requests).used().items, 2);
        drop(r1.take_ticket());
        drop(r2.take_ticket());
        drop(r1);
        drop(r2);
        drop(ledger);
        drop(sender);
        drop(receiver);
        Ok(())
    });
}

#[test]
fn original_busy_envelope_is_retried_before_acceptance_without_duplicate_preparation() {
    on_owner(|ctx| async move {
        let (sender, mut receiver) = mailbox::<1, 1>(&ctx).map_err(error)?;
        let own = binding(&ctx);
        let mut partitions = Partitions::<1>::new(&ctx).map_err(error)?;
        partitions.insert(&ctx, own.clone()).map_err(error)?;
        let ledger =
            ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
        let make = |value| {
            Dispatch::new(
                ledger.reserve(ReplyMode::NoResponse, value).unwrap(),
                &ctx,
                frame(&ctx, value as u8),
                [Destination {
                    binding: own.clone(),
                    range: 0..1,
                    operation_bytes: 1,
                }],
                Instant::now() + WAIT,
            )
            .unwrap()
        };
        let (mut first, receipt1) = make(1);
        first.send(0, &sender).map_err(error)?;
        first.finish().map_err(error)?;
        let (mut second, receipt2) = make(2);
        // Full queue deterministically exercises the exact typed refusal seen in
        // the real cross-owner transfer-lock race, without timing that race.
        assert_eq!(
            second.send(0, &sender),
            Err(SendError::NoAdmission(NoAdmission::Busy))
        );
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            Capacity::ZERO
        );
        let preparations = Arc::new(Mutex::new(Vec::new()));
        let observed = preparations.clone();
        let consumer_ctx = ctx.clone();
        ctx.spawn(async move {
            // This task cannot be polled until send_original yields on Busy.
            for _ in 0..2 {
                let observed = observed.clone();
                let mut stop = Box::pin(consumer_ctx.stop()?);
                let mut receiving = Box::pin(partitions.process_one(
                    &consumer_ctx,
                    &mut receiver,
                    move |_, data| {
                        let value = data[0];
                        observed.lock().unwrap().push(value);
                        async move { Ok(value as u64) }
                    },
                ));
                let received = poll_fn(|cx| {
                    if stop.as_mut().poll(cx).is_ready() {
                        return std::task::Poll::Ready(Ok(false));
                    }
                    receiving.as_mut().poll(cx)
                })
                .await?;
                if !received {
                    return Ok(());
                }
            }
            Ok(())
        })
        .map_err(error)?;
        let refusals = send_original(&mut second, 0, &sender).await?;
        assert!(refusals > 0);
        second.finish().map_err(error)?;
        assert_eq!(
            receipt1.wait().map_err(error)?.await,
            [Some(Outcome::Completed(1))]
        );
        assert_eq!(
            receipt2.wait().map_err(error)?.await,
            [Some(Outcome::Completed(2))]
        );
        assert_eq!(*preparations.lock().unwrap(), vec![1, 2]);
        drop(receipt1.take_ticket());
        drop(receipt2.take_ticket());
        drop(receipt1);
        drop(receipt2);
        ctx.reap().await?;
        Ok(())
    });
}

#[test]
fn cancellation_expiry_stale_versions_and_partition_pressure_run_no_handler() {
    on_owner(|ctx| async move {
        let (sender, mut receiver) = mailbox::<1, 2>(&ctx).map_err(error)?;
        let own = binding(&ctx);
        let mut partitions = Partitions::<1>::new(&ctx).map_err(error)?;
        partitions.insert(&ctx, own.clone()).map_err(error)?;
        for case in 0..8 {
            let ledger =
                ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
            let mut stale = own.clone();
            let mut bytes = 1;
            match case {
                2 => stale.config = ConfigVersion::new(2).unwrap(),
                3 => stale.epoch = LeaderEpoch::new(1).unwrap(),
                4 => bytes = ctx.config().raw().limits.partition_bytes + 1,
                5 => stale.assignment = AssignmentGeneration::new(2).unwrap(),
                6 => {
                    stale.partition =
                        PartitionId::new(own.partition.cluster(), own.partition.topic(), 1).unwrap()
                }
                7 => {
                    assert!(partitions.fence(own.partition));
                }
                _ => {}
            }
            let deadline = if case == 1 {
                Instant::now() - Duration::from_millis(1)
            } else {
                Instant::now() + WAIT
            };
            let ticket = ledger.reserve(ReplyMode::NoResponse, case).map_err(error)?;
            let (mut dispatch, receipt) = Dispatch::new(
                ticket,
                &ctx,
                frame(&ctx, 0),
                [Destination {
                    binding: stale,
                    range: 0..1,
                    operation_bytes: bytes,
                }],
                deadline,
            )
            .map_err(error)?;
            dispatch.send(0, &sender).map_err(error)?;
            dispatch.finish().map_err(error)?;
            if case == 0 {
                receipt.cancel();
            }
            partitions
                .process_one(&ctx, &mut receiver, |_, _| forbidden_handler())
                .await?;
            let expected = match case {
                0 => NoAdmission::Cancelled,
                1 => NoAdmission::Expired,
                4 => NoAdmission::Pressure,
                _ => NoAdmission::StaleBinding,
            };
            assert_eq!(receipt.outcomes(), [Some(Outcome::Rejected(expected))]);
            assert_eq!(
                ctx.counts().budget(Count::Operations).used(),
                Capacity::ZERO
            );
            assert_eq!(ctx.counts().budget(Count::Requests).used().items, 1);
            drop(receipt.take_ticket());
            drop(receipt);
            drop(ledger);
            assert_eq!(ctx.counts().budget(Count::Requests).used(), Capacity::ZERO);
        }
        Ok(())
    });
}

#[test]
fn single_receipt_waiter_parks_and_drop_releases_its_slot() {
    on_owner(|ctx| async move {
        let (sender, mut receiver) = mailbox::<1, 2>(&ctx).map_err(error)?;
        let own = binding(&ctx);
        let mut partitions = Partitions::<1>::new(&ctx).map_err(error)?;
        partitions.insert(&ctx, own.clone()).map_err(error)?;
        let ledger =
            ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
        let (mut dispatch, receipt) = Dispatch::new(
            ledger.reserve(ReplyMode::NoResponse, 7).unwrap(),
            &ctx,
            frame(&ctx, 7),
            [Destination {
                binding: own,
                range: 0..1,
                operation_bytes: 1,
            }],
            Instant::now() + WAIT,
        )
        .map_err(error)?;
        dispatch.send(0, &sender).map_err(error)?;
        dispatch.finish().map_err(error)?;
        let waiter = receipt.wait().map_err(error)?;
        assert!(receipt.wait().is_err());
        drop(waiter);
        partitions
            .process_one(&ctx, &mut receiver, |_, _| async {
                compio::time::sleep(Duration::from_millis(10)).await;
                Ok(7)
            })
            .await?;
        assert_eq!(
            receipt.wait().map_err(error)?.await,
            [Some(Outcome::Completed(7))]
        );
        let ticket = receipt.take_ticket().unwrap();
        ticket.finish(true, 0).map_err(error)?;
        drop(ticket);
        drop(receipt);
        assert!(ledger.take_ready().map_err(error)?.is_none());
        assert_eq!(ledger.inflight(), 0);
        Ok(())
    });
}

#[test]
fn configured_factory_bounds_and_invalid_ranges_fail_before_any_dispatch() {
    on_owner(|ctx| async move {
        assert!(mailbox::<1, 257>(&ctx).is_err());
        assert!(mailbox::<129, 1>(&ctx).is_err());
        assert!(Partitions::<129>::new(&ctx).is_err());
        let ledger =
            ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
        let result = Dispatch::new(
            ledger.reserve(ReplyMode::NoResponse, 0).unwrap(),
            &ctx,
            frame(&ctx, 0),
            [Destination {
                binding: binding(&ctx),
                range: 0..2,
                operation_bytes: 0,
            }],
            Instant::now() + WAIT,
        );
        assert!(result.is_err());
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            Capacity::ZERO
        );
        Ok(())
    });
}

#[test]
fn accepted_future_panic_is_unknown_and_never_a_retryable_rejection() {
    let (tx, rx) = mpsc::sync_channel(1);
    let mut foundation = Foundation::start(workers(), move |ctx| {
        let tx = tx.clone();
        async move {
            if ctx.shard() == 0 {
                let (sender, mut receiver) = mailbox::<1, 1>(&ctx).map_err(error)?;
                let own = binding(&ctx);
                let mut partitions = Partitions::<1>::new(&ctx).map_err(error)?;
                partitions.insert(&ctx, own.clone()).map_err(error)?;
                let ledger = ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config())
                    .map_err(error)?;
                let (mut dispatch, receipt) = Dispatch::new(
                    ledger.reserve(ReplyMode::NoResponse, 0).unwrap(),
                    &ctx,
                    frame(&ctx, 1),
                    [Destination {
                        binding: own,
                        range: 0..1,
                        operation_bytes: 1,
                    }],
                    Instant::now() + WAIT,
                )
                .map_err(error)?;
                dispatch.send(0, &sender).map_err(error)?;
                dispatch.finish().map_err(error)?;
                tx.try_send(receipt)
                    .map_err(|_| error("fixture receipt channel full"))?;
                partitions
                    .process_one(&ctx, &mut receiver, |_, _| async {
                        if std::hint::black_box(true) {
                            panic!("intentional accepted future panic")
                        }
                        Ok(0)
                    })
                    .await?;
                ctx.stop()?.await;
                // Keep the connection owner alive until failure closes admission.
                drop(ledger);
            } else {
                ctx.stop()?.await;
            }
            Ok(())
        }
    })
    .unwrap();
    let receipt = rx.recv_timeout(WAIT).unwrap();
    let until = Instant::now() + WAIT;
    while !receipt.is_complete() && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
    let complete = receipt.is_complete();
    let outcome = receipt.outcomes();
    let drained = foundation.drain(WAIT).unwrap();
    assert!(
        drained
            .owners
            .iter()
            .all(|owner| owner.driver == test_driver())
    );
    assert!(complete);
    assert_eq!(outcome, [Some(Outcome::Unknown)]);
    assert!(drained.failure.is_some());
    assert_eq!(foundation.counts().budget(Count::Requests).used().items, 1);
    assert!(foundation.memory().pool(Pool::Ingress).used().bytes > 0);
    assert_eq!(
        foundation.counts().budget(Count::Operations).used(),
        Capacity::ZERO
    );
    drop(receipt.take_ticket());
    drop(receipt);
    assert_eq!(
        foundation.counts().budget(Count::Requests).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.memory().pool(Pool::Ingress).used(),
        Capacity::ZERO
    );
    assert_eq!(
        foundation.memory().pool(Pool::Native).used(),
        Capacity::ZERO
    );
}

#[test]
fn maximum_fanout_preflights_one_shared_megabyte_and_reconciles_all_credit() {
    on_owner(|ctx| async move {
        let before = ctx.memory().pool(Pool::Ingress).used();
        let ledger =
            ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
        let own = binding(&ctx);
        let body = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), 1024 * 1024)
            .unwrap()
            .try_share(ctx.memory().pool(Pool::Ingress))
            .unwrap();
        let destinations: [Destination; 128] = std::array::from_fn(|i| {
            let mut binding = own.clone();
            binding.partition =
                PartitionId::new(own.partition.cluster(), own.partition.topic(), i as i32).unwrap();
            Destination {
                binding,
                range: i..i + 1,
                operation_bytes: 1,
            }
        });
        let (mut dispatch, receipt) = Dispatch::new(
            ledger.reserve(ReplyMode::NoResponse, 128).unwrap(),
            &ctx,
            body,
            destinations,
            Instant::now() + WAIT,
        )
        .map_err(error)?;
        let live = ctx.memory().pool(Pool::Ingress).used();
        assert!(live.bytes >= before.bytes + 1024 * 1024);
        assert!(
            live.bytes < before.bytes + 2 * 1024 * 1024,
            "fanout copied the shared backing"
        );
        assert_eq!(ctx.counts().budget(Count::Requests).used().items, 1);
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            Capacity::ZERO
        );
        assert!(!receipt.is_complete());
        for i in 0..128 {
            assert!(dispatch.reject(i, NoAdmission::StaleBinding));
        }
        dispatch.finish().map_err(error)?;
        assert_eq!(
            receipt.wait().map_err(error)?.await,
            [Some(Outcome::Rejected(NoAdmission::StaleBinding)); 128]
        );
        assert_eq!(ctx.counts().budget(Count::Requests).used().items, 1);
        drop(receipt.take_ticket());
        drop(receipt);
        drop(ledger);
        assert_eq!(ctx.memory().pool(Pool::Ingress).used(), before);
        assert_eq!(ctx.counts().budget(Count::Requests).used(), Capacity::ZERO);
        Ok(())
    });
}

#[test]
fn duplicate_destinations_are_rejected_before_dispatch_or_execution() {
    on_owner(|ctx| async move {
        let ledger =
            ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
        let own = binding(&ctx);
        let result = Dispatch::new(
            ledger.reserve(ReplyMode::NoResponse, 0).unwrap(),
            &ctx,
            frame(&ctx, 0),
            [
                Destination {
                    binding: own.clone(),
                    range: 0..1,
                    operation_bytes: 1,
                },
                Destination {
                    binding: own,
                    range: 0..1,
                    operation_bytes: 1,
                },
            ],
            Instant::now() + WAIT,
        );
        assert!(result.is_err());
        assert!(ledger.is_closed());
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            Capacity::ZERO
        );
        assert_eq!(ctx.counts().budget(Count::Requests).used(), Capacity::ZERO);
        Ok(())
    });
}

#[test]
fn retired_inventory_keeps_partition_identity_and_quota_until_accepted_completion() {
    on_owner(|ctx| async move {
        let (sender, mut receiver) = mailbox::<1, 1>(&ctx).map_err(error)?;
        let baseline = ctx.memory().pool(Pool::Native).used();
        let own = binding(&ctx);
        let mut partitions = Partitions::<1>::new(&ctx).map_err(error)?;
        partitions.insert(&ctx, own.clone()).map_err(error)?;
        let ledger =
            ConnectionLedger::new(ctx.memory(), ctx.counts(), ctx.config()).map_err(error)?;
        let (mut dispatch, receipt) = Dispatch::new(
            ledger.reserve(ReplyMode::NoResponse, 0).unwrap(),
            &ctx,
            frame(&ctx, 0),
            [Destination {
                binding: own,
                range: 0..1,
                operation_bytes: 1,
            }],
            Instant::now() + WAIT,
        )
        .map_err(error)?;
        dispatch.send(0, &sender).map_err(error)?;
        dispatch.finish().map_err(error)?;
        let release = Arc::new(AtomicBool::new(false));
        partitions
            .process_one(&ctx, &mut receiver, {
                let release = release.clone();
                move |_, _| async move {
                    wait_until(|| release.load(Ordering::Acquire))
                        .await
                        .map_err(|_| -1)?;
                    Ok(0)
                }
            })
            .await?;
        drop(partitions);
        assert_eq!(ctx.counts().budget(Count::Partitions).used().items, 1);
        assert_eq!(ctx.counts().budget(Count::Operations).used().items, 1);
        assert!(ctx.memory().pool(Pool::Native).used().bytes > 0);
        release.store(true, Ordering::Release);
        assert_eq!(
            receipt.wait().map_err(error)?.await,
            [Some(Outcome::Completed(0))]
        );
        assert_eq!(
            ctx.counts().budget(Count::Partitions).used(),
            Capacity::ZERO
        );
        ctx.reap().await?;
        assert_eq!(
            ctx.counts().budget(Count::Operations).used(),
            Capacity::ZERO
        );
        assert_eq!(ctx.memory().pool(Pool::Native).used(), baseline);
        let ticket = receipt.take_ticket().unwrap();
        ticket.finish(true, 0).map_err(error)?;
        drop(ticket);
        drop(receipt);
        assert!(ledger.take_ready().map_err(error)?.is_none());
        Ok(())
    });
}
