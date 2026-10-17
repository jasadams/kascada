//! Bounded handoff controls only; actual actor/file durability is qualified by
//! the canonical append integration fixtures in the parent module.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::Wake;
struct Signal(AtomicUsize);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn frontier() -> AppendFrontiers {
    AppendFrontiers {
        l: 0,
        a: 0,
        d: 0,
        c: 0,
        source_position: 160,
        source_generation: 1,
        group_sequence: 0,
    }
}
fn mailbox(budget: &Budget) -> LeasedArc<Mailbox> {
    LeasedArc::try_new(
        budget,
        Mailbox(Mutex::new(MailboxState {
            gate: Gate::Running,
            next_order: 0,
            actor: None,
            ready_waiter: None,
            ready_waiting: false,
            frontiers: frontier(),
            panic_requested: false,
            stop_requested: false,
            position_busy: None,
            source_pause: None,
            slots: std::array::from_fn(|_| Slot {
                kind: ReplyKind::Flush,
                generation: 0,
                order: 0,
                interested: false,
                state: SlotState::Empty,
                waiter: None,
            }),
        })),
    )
    .map_err(|(_, e)| e)
    .unwrap()
}
fn ticket(mailbox: &LeasedArc<Mailbox>, generation: u64) -> Ticket {
    let mut state = mailbox.get().0.lock().unwrap();
    state.slots[0] = Slot {
        kind: ReplyKind::Flush,
        generation,
        order: generation,
        interested: true,
        state: SlotState::Pending {
            group: generation,
            range: None,
        },
        waiter: None,
    };
    Ticket {
        mailbox: mailbox.try_clone().unwrap(),
        slot: 0,
        generation,
        finished: false,
    }
}
#[test]
fn lost_interest_preserves_accepted_slot_until_actual_terminal_and_controls_retire() {
    let budget = Budget::new(Capacity::new(1 << 20, 32));
    let mailbox = mailbox(&budget);
    let held = budget.used();
    let ticket = ticket(&mailbox, 1);
    assert!(budget.used().bytes > held.bytes);
    drop(ticket);
    {
        let state = mailbox.get().0.lock().unwrap();
        assert!(!state.slots[0].interested);
        assert!(matches!(
            state.slots[0].state,
            SlotState::Pending { group: 1, .. }
        ));
    }
    assert_eq!(budget.used(), held);
    mailbox.get().complete(0, Reply::Flush(Ok(frontier())));
    assert!(matches!(
        mailbox.get().0.lock().unwrap().slots[0].state,
        SlotState::Empty
    ));
    drop(mailbox);
    assert_eq!(budget.used(), Capacity::ZERO);
}
#[test]
fn completed_old_ticket_cannot_clear_reused_generation_and_waiter_is_single_terminal() {
    let budget = Budget::new(Capacity::new(1 << 20, 32));
    let mailbox = mailbox(&budget);
    let mut old = ticket(&mailbox, 1);
    let signal = Arc::new(Signal(AtomicUsize::new(0)));
    let waker = Waker::from(signal.clone());
    let mut context = Context::from_waker(&waker);
    assert!(old.poll_reply(&mut context).is_pending());
    mailbox.get().complete(0, Reply::Flush(Ok(frontier())));
    assert_eq!(signal.0.load(Ordering::SeqCst), 1);
    assert!(matches!(
        old.poll_reply(&mut context),
        Poll::Ready(Reply::Flush(Ok(_)))
    ));
    let new = ticket(&mailbox, 2);
    drop(old);
    assert!(matches!(
        mailbox.get().0.lock().unwrap().slots[0].state,
        SlotState::Pending { group: 2, .. }
    ));
    assert!(mailbox.get().0.lock().unwrap().slots[0].waiter.is_none());
    drop(new);
    mailbox
        .get()
        .complete(0, Reply::Flush(Err(AppendError::Closed)));
    drop(mailbox);
    assert_eq!(budget.used(), Capacity::ZERO);
}

#[test]
fn retirement_guard_fences_actual_owner_wakes_typed_waiters_and_returns_queued_source() {
    use crate::buffer::OwnedBuffer;
    use crate::storage::creation::tests::{Fixture, check};
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let error = |e: StorageError| WorkerError(e.to_string());
        let bytes = include_bytes!("../../../../tools/codec-fixtures/vectors/java-none.batch");
        let mut source = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Ingress), bytes.len())
            .map_err(|e| WorkerError(e.to_string()))?;
        source.as_mut_slice().copy_from_slice(bytes);
        let source = source
            .try_share(ctx.memory().pool(Pool::Ingress))
            .map_err(|(_, e)| WorkerError(e.to_string()))?;
        let receipt = owner
            .validate_native(source, 0..bytes.len())
            .map_err(|(_, _, e)| error(e))?;
        let CpuValue::Native(Ok(proof)) = receipt
            .await
            .into_value(&ctx)
            .map_err(|e| WorkerError(e.to_string()))?
        else {
            return Err(WorkerError("queued proof".into()));
        };
        let pointer = proof.source().as_ptr();
        let mailbox = mailbox(ctx.memory().pool(Pool::Native));
        let mut native = ticket(&mailbox, 1);
        {
            let mut state = mailbox.get().0.lock().unwrap();
            state.gate = Gate::Starting;
            state.slots[0].kind = ReplyKind::Native;
            state.slots[0].state = SlotState::Queued(Request::Native {
                proof,
                binding: owner.binding().clone(),
                deadline: Instant::now() + std::time::Duration::from_secs(10),
            });
            state.slots[1] = Slot {
                kind: ReplyKind::Flush,
                generation: 1,
                order: 2,
                interested: true,
                state: SlotState::Processing,
                waiter: None,
            };
        }
        let mut flush = Ticket {
            mailbox: mailbox.try_clone().unwrap(),
            slot: 1,
            generation: 1,
            finished: false,
        };
        let signal = Arc::new(Signal(AtomicUsize::new(0)));
        let waker = Waker::from(signal.clone());
        let mut context = Context::from_waker(&waker);
        assert!(native.poll_reply(&mut context).is_pending());
        assert!(flush.poll_reply(&mut context).is_pending());
        mailbox.get().0.lock().unwrap().ready_waiter = Some(waker.clone());
        let guard = MailboxRetirement {
            mailbox: mailbox.try_clone().unwrap(),
            scope: owner.handle_scope().map_err(error)?,
            ctx: ctx.clone(),
            active: true,
        };
        drop(guard);
        assert!(owner.verify_storage().is_err());
        assert_eq!(signal.0.load(Ordering::SeqCst), 3);
        match native.poll_reply(&mut context) {
            Poll::Ready(Reply::Native(Err(AppendRejection {
                error: AppendError::Offline,
                native: Some(proof),
            }))) => {
                assert_eq!(proof.source().as_ptr(), pointer);
                assert_eq!(proof.source(), bytes);
                drop(proof);
            }
            _ => panic!("exact queued source retirement"),
        }
        assert!(matches!(
            flush.poll_reply(&mut context),
            Poll::Ready(Reply::Flush(Err(AppendError::Offline)))
        ));
        drop((native, flush, mailbox, owner));
        Ok(())
    });
}

#[test]
fn actual_tracked_actor_panic_wakes_ready_and_terminal_requests_and_retires_on_joins() {
    use crate::{
        config::BrokerConfig,
        identity::AssignmentGeneration,
        resources::Count,
        routing::Partitions,
        runtime::Foundation,
        storage::{
            AuthorityInput, AuthorityLifecycle, PartitionOwner, TopicLimits,
            creation::tests::{Fixture, definition},
        },
        worker_config::{CpuEnvironment, CpuPolicy, DriverMode, StartupPolicy, WorkerOptions},
    };
    eprintln!(
        "actor layouts: inner={} outer={} driver={} mailbox={}",
        actor_frame_size(),
        size_of::<ActorTask>(),
        size_of::<Driver>(),
        size_of::<Mailbox>()
    );
    for point in [
        ActorPanicPoint::BeforeInitialDispatch,
        ActorPanicPoint::AfterMembership,
        ActorPanicPoint::BeforeIo(2),
        ActorPanicPoint::DuringIo(2),
    ] {
        let fixture = Fixture::new();
        let config = BrokerConfig {
            shards: 1,
            ..BrokerConfig::default()
        }
        .validate()
        .unwrap();
        let mode = if std::env::var("KASCADA_TEST_DRIVER").as_deref() == Ok("native") {
            DriverMode::Native
        } else {
            DriverMode::Polling
        };
        let options = WorkerOptions {
            driver: mode,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap();
        let path = fixture.0.clone();
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let mut foundation = Foundation::start(options, move |ctx| {
            let path = path.clone();
            let sender = sender.clone();
            async move {
                let error = |e: &dyn std::fmt::Display| WorkerError(e.to_string());
                let io = IoAdapter::new(&ctx).map_err(|e| error(&e))?;
                let receipt = crate::storage::root::RootLease::acquire(&ctx, &io, &path)
                    .map_err(|e| error(&e))?;
                let root = receipt
                    .wait()
                    .map_err(|e| error(&e))?
                    .await
                    .map_err(|e| error(&e))?
                    .map_err(|e| error(&e))?;
                drop(receipt);
                let intent = definition();
                let binding = Binding {
                    partition: intent.identity.partition,
                    owner: ctx.token(),
                    assignment: AssignmentGeneration::new(1).unwrap(),
                    config: intent.config_revision,
                    epoch: intent.creation_epoch,
                };
                let mut routes = Partitions::<1>::new(&ctx).map_err(|e| error(&e))?;
                routes
                    .insert(&ctx, binding.clone())
                    .map_err(|e| error(&e))?;
                let authority = AuthorityInput::new(
                    root.identity(),
                    intent.identity,
                    binding.assignment,
                    binding.config,
                    binding.epoch,
                    intent.catalog_revision,
                    1,
                    intent.operation,
                    AuthorityLifecycle::Preparing,
                )
                .map_err(|e| error(&e))?;
                let owner = PartitionOwner::bind(
                    &ctx,
                    root.try_clone().unwrap(),
                    routes.claim_storage(&ctx, binding.partition).unwrap(),
                    authority,
                    TopicLimits {
                        native_bytes: 1048576,
                        expanded_bytes: 16777216,
                        records: 65536,
                    },
                )
                .map_err(|e| error(&e))?;
                let (_, known) = crate::storage::authority::qualification::issue(
                    &ctx, &io, &owner, 42, 46, false,
                )
                .await?;
                let partition =
                    super::super::tests::prepared(&ctx, &io, &root, owner, intent).await?;
                let gate = if matches!(point, ActorPanicPoint::DuringIo(_)) {
                    Some(
                        crate::io::append_parts::qualification::SyncGate::prepare(&ctx)
                            .map_err(|e| error(&e))?,
                    )
                } else {
                    None
                };
                let handle = if let Some(gate) = &gate {
                    AppendHandle::start_sync_fixture(
                        partition,
                        io.clone(),
                        Some(known),
                        2,
                        gate.try_clone().map_err(|e| error(&e))?,
                        Some(point),
                    )
                    .await
                } else {
                    AppendHandle::start_fixture(partition, io.clone(), Some(known), point).await
                }
                .map_err(|e| error(&e))?;
                if point == ActorPanicPoint::BeforeInitialDispatch {
                    assert!(matches!(handle.ready().await, Err(AppendError::Offline)));
                } else {
                    handle.ready().await.map_err(|e| error(&e))?;
                    let proof = super::super::tests::actor_native(
                        &ctx,
                        &handle,
                        include_bytes!("../../../../tools/codec-fixtures/vectors/java-none.batch"),
                    )
                    .await?;
                    let append = handle
                        .submit(
                            proof,
                            binding,
                            Instant::now() + std::time::Duration::from_secs(10),
                        )
                        .map_err(|(_, e)| error(&e))?;
                    if let Some(gate) = &gate {
                        gate.entered().await;
                        assert_eq!(handle.frontiers().a, 3);
                        assert_eq!(handle.frontiers().c, 0);
                        assert!(ctx.counts().budget(Count::FileJobs).used().items > 0);
                        handle.fixture_panic();
                    }
                    let rejected = append
                        .await
                        .expect_err("actor panic cannot acknowledge append");
                    assert!(matches!(rejected.error, AppendError::Offline));
                    assert!(rejected.native.is_none());
                    assert!(handle.frontiers().c == 0);
                    if let Some(gate) = &gate {
                        gate.release();
                    }
                }
                drop((handle, gate));
                sender.send(()).map_err(|e| error(&e))?;
                ctx.stop()?.await;
                Ok(())
            }
        })
        .unwrap();
        receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
        let report = foundation
            .drain(std::time::Duration::from_secs(10))
            .unwrap();
        assert!(
            report
                .failure
                .as_ref()
                .is_some_and(|e| e.to_string().contains("local task panicked")),
            "{:?}",
            report.failure
        );
        for pool in Pool::ALL {
            assert_eq!(
                foundation.memory().pool(pool).used(),
                Capacity::ZERO,
                "{point:?} {pool:?}"
            );
        }
        for count in Count::ALL {
            assert_eq!(
                foundation.counts().budget(count).used(),
                Capacity::ZERO,
                "{point:?} {count:?}"
            );
        }
    }
}

#[test]
fn recovery_mapper_preserves_direct_and_nested_cpu_pressure() {
    use crate::storage::{
        recovery::RecoveryError, snapshot_inspection::InspectionError, source_replay::ReplayError,
    };
    for error in [
        RecoveryError::Cpu(CpuFailure::Pressure),
        RecoveryError::Source(ReplayError::Cpu(CpuFailure::Pressure)),
        RecoveryError::Snapshot(InspectionError::Cpu(CpuFailure::Pressure)),
    ] {
        assert!(matches!(recovery_failure(error), AppendError::Pressure));
    }
    assert!(matches!(
        recovery_failure(RecoveryError::Cpu(CpuFailure::WorkerPanicked)),
        AppendError::Cpu(CpuFailure::WorkerPanicked)
    ));
    assert!(matches!(
        recovery_failure(RecoveryError::Source(ReplayError::Cpu(
            CpuFailure::InvalidInput
        ))),
        AppendError::Damage
    ));
}
