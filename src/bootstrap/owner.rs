//! Local mutable startup custody. Only immutable commands/results cross shards.
use super::*;
use crate::{
    identity::AssignmentGeneration,
    routing::{Binding, Partitions},
    storage::{
        AuthorityInput, AuthorityLifecycle, PartitionOwner, PreparedPartition, TopicLimits,
        append::{AppendHandle, RecoveryOrigin},
        authority::{EpochGrant, KnownProducerAuthority},
        creation::{CreationGrant, CreationIntent},
    },
};
use std::rc::Rc;
type OwnerOperation<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Response, WorkerError>> + 'a>>;
struct Entry {
    _route: Partitions<1>,
    partition: crate::identity::PartitionId,
    binding: Binding,
    identity: crate::codec::envelope::StorageIdentity,
    boot: u64,
    prepared: Option<PreparedPartition>,
    handle: Option<AppendHandle>,
    #[cfg(test)]
    validation_gate: Option<crate::io::append_parts::qualification::SyncGate>,
}
pub(super) struct Owner {
    ctx: ShardContext,
    pub(super) io: Rc<IoAdapter>,
    entries: Vec<Entry>,
    _credit: Lease,
    pub(super) catalog: Option<Catalog>,
    producers: Option<catalog::ProducerAuthority>,
}
impl Owner {
    pub(super) fn new(ctx: &ShardContext) -> Result<Self, WorkerError> {
        let capacity = ctx.config().raw().limits.partitions as usize;
        let credit = ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(
                (capacity * size_of::<Entry>() + size_of::<Self>()) as u64,
                1,
            ))
            .map_err(error)?;
        let mut entries = Vec::new();
        entries.try_reserve_exact(capacity).map_err(error)?;
        Ok(Self {
            ctx: ctx.clone(),
            io: IoAdapter::new(ctx).map_err(error)?,
            entries,
            catalog: None,
            producers: None,
            _credit: credit,
        })
    }
    pub(super) async fn serve(
        &mut self,
        slot: &Slot,
        receiver: &mut crate::routing::Receiver<128, 32>,
    ) -> Result<(), WorkerError> {
        #[allow(clippy::large_enum_variant)] // The paid owner future includes this fixed handoff union.
        enum Next {
            Control(Option<Request>),
            Data(Option<crate::routing::Envelope<128>>),
        }
        let mut data_first = false;
        loop {
            data_first = !data_first;
            self.ctx.reap_bounded()?;
            let next = {
                let control = slot.next(&self.ctx);
                let data = receiver.receive();
                let mut control = std::pin::pin!(control);
                let mut data = std::pin::pin!(data);
                poll_fn(|cx| {
                    use std::future::Future;
                    if data_first && let Poll::Ready(r) = data.as_mut().poll(cx) {
                        return Poll::Ready(Ok(Next::Data(r)));
                    }
                    if let Poll::Ready(r) = control.as_mut().poll(cx) {
                        return Poll::Ready(r.map(Next::Control));
                    }
                    data.as_mut().poll(cx).map(|r| Ok(Next::Data(r)))
                })
                .await?
            };
            match next {
                Next::Control(None) | Next::Data(None) => break,
                Next::Control(Some(request)) => {
                    let result = match self.execute(request) {
                        Ok(future) => future.await,
                        Err(e) => Err(e),
                    };
                    slot.complete(result);
                }
                Next::Data(Some(envelope)) => {
                    let deadline = envelope.deadline();
                    let Some(entry) = self
                        .entries
                        .iter_mut()
                        .find(|e| e.partition == envelope.destination.binding.partition)
                    else {
                        envelope.reject(crate::routing::NoAdmission::StaleBinding);
                        continue;
                    };
                    let handle = entry
                        .handle
                        .as_ref()
                        .ok_or(5)
                        .and_then(|h| h.try_clone().map_err(append_error));
                    #[cfg(test)]
                    let validation_gate = entry.validation_gate.take();
                    let ctx = self.ctx.clone();
                    let producers = self.producers.clone();
                    let identity = entry.identity;
                    let boot = entry.boot;
                    entry
                        ._route
                        .process_prepared(
                            &self.ctx,
                            envelope,
                            move |binding, frame, range| async move {
                                let submitted = async {
                                    let handle = handle?;
                                    let bytes = &frame.as_slice()[range.clone()];
                                    if bytes.len() >= 23
                                        && ![0i16, 3].contains(&i16::from_be_bytes(
                                            bytes[21..23].try_into().unwrap(),
                                        ))
                                    {
                                        return Err(43);
                                    }

                                    #[cfg(test)]
                                    if let Some(gate) = validation_gate {
                                        gate.wait_release().await;
                                    }
                                    let validation = handle
                                        .validate_native(frame, range)
                                        .map_err(|(_, _, e)| storage_error(e))?;
                                    let value =
                                        validation.await.into_value(&ctx).map_err(|_| 56)?;
                                    let crate::cpu::CpuValue::Native(proof) = value else {
                                        return Err(56);
                                    };
                                    let proof = proof.map_err(native_error)?;
                                    if proof.summary().producer_id() >= 0 {
                                        let authority = producers.as_ref().ok_or(59)?;
                                        authority
                                            .check(identity, boot, proof.summary().producer_id())
                                            .map_err(|e| match e {
                                                catalog::CatalogError::Invalid => 59,
                                                _ => 5,
                                            })?;
                                        // The canonical partition actor owns sequence/epoch
                                        // admission, durable activity and retry receipts.
                                    }
                                    let appended = handle
                                        .submit(proof, binding, deadline)
                                        .map_err(|(_, e)| append_error(e))?;
                                    Ok::<_, i32>(appended)
                                }
                                .await;
                                crate::routing::PreparedOperation(ProduceTerminal(submitted))
                            },
                        )
                        .await?;
                }
            }
        }
        receiver.close();
        Ok(())
    }
    fn bind(
        &self,
        intent: CreationIntent,
        root: RootLease,
        epoch: crate::identity::LeaderEpoch,
        boot: u64,
        config: catalog::TopicConfig,
        lifecycle: AuthorityLifecycle,
    ) -> Result<(Partitions<1>, PartitionOwner), WorkerError> {
        if self.entries.len() == self.entries.capacity()
            || self
                .entries
                .iter()
                .any(|e| e.partition == intent.identity.partition)
        {
            return Err(error("owner partition bound exceeded or duplicate"));
        }
        let binding = Binding {
            partition: intent.identity.partition,
            owner: self.ctx.token(),
            assignment: AssignmentGeneration::new(1).map_err(error)?,
            config: intent.config_revision,
            epoch,
        };
        let authority = AuthorityInput::new(
            root.identity(),
            intent.identity,
            binding.assignment,
            binding.config,
            binding.epoch,
            intent.catalog_revision,
            boot,
            intent.operation,
            lifecycle,
        )
        .map_err(error)?;
        let mut route = Partitions::<1>::new(&self.ctx).map_err(error)?;
        route.insert(&self.ctx, binding.clone()).map_err(error)?;
        let l = &self.ctx.config().raw().limits;
        let owner = PartitionOwner::bind(
            &self.ctx,
            root,
            route
                .claim_storage(&self.ctx, binding.partition)
                .map_err(error)?,
            authority,
            TopicLimits {
                native_bytes: config.max_message_bytes as usize,
                expanded_bytes: l.expanded_batch_bytes as usize,
                records: l.records_per_batch as u32,
            },
        )
        .map_err(error)?;
        Ok((route, owner))
    }
    #[inline(never)]
    pub(super) fn execute(&mut self, request: Request) -> Result<OwnerOperation<'_>, WorkerError> {
        let memory = self.ctx.memory().pool(Pool::Native).clone();
        let future = self.execute_inner(request);
        Ok(paid_pin(future, &memory)?)
    }
    async fn execute_inner(&mut self, request: Request) -> Result<Response, WorkerError> {
        match request {
            Request::ProducerAuthority(authority) => {
                if self.producers.is_some() || !self.entries.is_empty() {
                    return Err(error("producer authority already installed"));
                }
                self.producers = Some(authority);
                Ok(Response::ProducerAuthority)
            }
            Request::AllocateProducer => {
                let allocated = async {
                    let catalog = self.catalog.as_ref().ok_or(catalog::CatalogError::Closed)?;
                    let result = catalog.submit(Command::View)?.await?;
                    let CatalogResult::View(view) = result else {
                        return Err(catalog::CatalogError::Unknown);
                    };
                    if view.is_bootstrapping() {
                        return Err(catalog::CatalogError::Stale);
                    }
                    let expected = view.preconditions();
                    drop(view);
                    let mut operation = [0u8; 16];
                    operation[..8].copy_from_slice(&expected.incarnation.to_be_bytes());
                    operation[8..].copy_from_slice(&expected.revision.to_be_bytes());
                    let result = catalog
                        .submit(Command::ReserveProducerIds {
                            expected,
                            operation,
                            count: 1,
                        })?
                        .await?;
                    let CatalogResult::ProducerRange(range) = result else {
                        return Err(catalog::CatalogError::Unknown);
                    };
                    Ok(range.first())
                }
                .await;
                Ok(Response::ProducerId(allocated.map_err(|e| match e {
                    catalog::CatalogError::Pressure(_) => 14,
                    _ => 56,
                })))
            }
            Request::Fetch {
                binding,
                epoch,
                offset,
            } => {
                let result = async {
                    self.ctx.validate(&binding.owner).map_err(|_| 5i16)?;
                    let entry = self
                        .entries
                        .iter()
                        .find(|e| e.partition == binding.partition)
                        .ok_or(3i16)?;
                    if entry.binding.assignment != binding.assignment
                        || entry.binding.config != binding.config
                        || entry.binding.epoch != binding.epoch
                    {
                        return Err(5);
                    }
                    let handle = entry.handle.as_ref().ok_or(5i16)?;
                    let current = handle
                        .startup_evidence()
                        .map_err(|e| append_error(e) as i16)?
                        .epoch;
                    if epoch < -1 {
                        return Err(42);
                    }
                    if epoch != -1 && epoch < current {
                        return Err(74);
                    }
                    if epoch > current {
                        return Err(75);
                    }
                    handle
                        .readback(offset)
                        .map_err(|e| append_error(e) as i16)?
                        .await
                        .map_err(|e| match e {
                            crate::storage::append::AppendError::Invalid => 1,
                            other => append_error(other) as i16,
                        })
                }
                .await;
                Ok(Response::Fetch(result))
            }
            Request::Position {
                binding,
                current_epoch,
                query,
            } => {
                use crate::protocol::positions::ResultPosition;
                let result = async {
                    self.ctx.validate(&binding.owner).map_err(|_| 5)?;
                    let entry = self
                        .entries
                        .iter()
                        .find(|e| e.partition == binding.partition)
                        .ok_or(3)?;
                    if entry.binding.assignment != binding.assignment
                        || entry.binding.config != binding.config
                        || entry.binding.epoch != binding.epoch
                    {
                        return Err(5);
                    }
                    let handle = entry.handle.as_ref().ok_or(5)?;
                    let evidence = handle.startup_evidence().map_err(append_error)?;
                    if evidence.identity.partition != binding.partition
                        || evidence.config != binding.config.get()
                        || evidence.epoch != binding.epoch.get()
                    {
                        return Err(5);
                    }
                    if matches!(query, crate::storage::append::PositionQuery::Epoch(e) if e < -1) {
                        return Err(42);
                    }
                    if current_epoch < -1 {
                        return Err(42);
                    }
                    if current_epoch != -1 && current_epoch < evidence.epoch {
                        return Err(74);
                    }
                    if current_epoch > evidence.epoch {
                        return Err(75);
                    }
                    let read = handle
                        .position(query)
                        .map_err(append_error)?
                        .await
                        .map_err(append_error)?;
                    read.position.ok_or(56)
                }
                .await;
                Ok(Response::Position(match result {
                    Ok(position) => ResultPosition { error: 0, position },
                    Err(code) => ResultPosition::refusal(code as i16),
                }))
            }
            Request::Discover { binding } => {
                self.ctx.validate(&binding.owner)?;
                let entry = self
                    .entries
                    .iter()
                    .find(|e| e.partition == binding.partition)
                    .ok_or_else(|| error("unknown discovery partition"))?;
                if entry.binding.assignment != binding.assignment
                    || entry.binding.config != binding.config
                    || entry.binding.epoch != binding.epoch
                {
                    return Err(error("stale discovery route"));
                }
                let evidence = entry
                    .handle
                    .as_ref()
                    .ok_or_else(|| error("nonserving discovery partition"))?
                    .startup_evidence()
                    .map_err(error)?;
                if evidence.identity.partition != binding.partition
                    || evidence.epoch != binding.epoch.get()
                    || evidence.config != binding.config.get()
                {
                    return Err(error("stale discovery authority"));
                }
                Ok(Response::Discovered)
            }
            Request::Prepare {
                receipt,
                config,
                boot,
            } => {
                let intent = *receipt.intent();
                let root = receipt.root.try_clone().map_err(error)?;
                let (route, owner) = self.bind(
                    intent,
                    root,
                    intent.creation_epoch,
                    boot,
                    config,
                    AuthorityLifecycle::Preparing,
                )?;
                let grant = CreationGrant::from_catalog(&self.ctx, &owner, receipt)
                    .map_err(|(_, e)| error(e))?;
                let permit = owner
                    .prepare_empty(grant, &self.io)
                    .map_err(|(_, _, e)| error(e))?;
                let response = permit.execute();
                let prepared = response
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(|e| error(e.error))?;
                drop(response);
                let evidence = *prepared.evidence();
                let binding = prepared.owner().binding().clone();
                self.entries.push(Entry {
                    _route: route,
                    binding,
                    identity: intent.identity,
                    boot,
                    partition: intent.identity.partition,
                    prepared: Some(prepared),
                    handle: None,
                    #[cfg(test)]
                    validation_gate: None,
                });
                Ok(Response::Prepared(evidence))
            }
            Request::Start { partition } => {
                let entry = self
                    .entries
                    .iter_mut()
                    .find(|e| e.partition == partition)
                    .ok_or_else(|| error("missing prepared owner"))?;
                let prepared = entry
                    .prepared
                    .take()
                    .ok_or_else(|| error("already started owner"))?;
                let known = KnownProducerAuthority::catalog(
                    prepared.owner(),
                    self.producers
                        .as_ref()
                        .ok_or_else(|| error("missing producer authority"))?
                        .clone(),
                )
                .map_err(error)?;
                #[cfg(test)]
                let binding = prepared.owner().binding().clone();
                #[cfg(test)]
                let fixture =
                    super::tests::produce_tests::produce_sync_fixture(&self.ctx, &prepared)?;
                #[cfg(test)]
                let handle = if let Some(stage) =
                    super::tests::produce_tests::produce_publication_fixture(&prepared)
                {
                    use super::tests::produce_tests::ProduceHoldStage;
                    use crate::io::publication::FixturePublicationFault;
                    match stage {
                        ProduceHoldStage::CheckpointFault(stage) => {
                            AppendHandle::start_checkpoint_fixture(
                                prepared,
                                self.io.clone(),
                                Some(known),
                                crate::storage::append::CheckpointPublicationFixture {
                                    fault: Some((
                                        stage as usize,
                                        FixturePublicationFault::DirectorySync,
                                    )),
                                    pause: None,
                                    after_burn: None,
                                },
                            )
                            .await
                        }
                        ProduceHoldStage::RollFault(stage) => {
                            AppendHandle::start_roll_fixture(
                                prepared,
                                self.io.clone(),
                                Some(known),
                                crate::storage::append::PublicationFixture {
                                    fault: Some((
                                        stage as usize,
                                        FixturePublicationFault::DirectorySync,
                                    )),
                                    pause: None,
                                    after_intent: None,
                                },
                            )
                            .await
                        }
                        _ => unreachable!("publication fixture stage"),
                    }
                    .map_err(|e| error(e.error))?
                } else if let Some(gate) =
                    super::tests::produce_tests::produce_namespace_fixture(&prepared)
                {
                    AppendHandle::start_roll_fixture(
                        prepared,
                        self.io.clone(),
                        Some(known),
                        crate::storage::append::PublicationFixture {
                            fault: None,
                            pause: Some((
                                1,
                                crate::io::publication::FixturePublicationBoundary::Rename,
                                gate,
                            )),
                            after_intent: None,
                        },
                    )
                    .await
                    .map_err(|e| error(e.error))?
                } else if let Some((stage, gate)) = fixture {
                    if stage == super::tests::produce_tests::ProduceHoldStage::Validation {
                        entry.validation_gate = Some(gate);
                        AppendHandle::start_known(prepared, self.io.clone(), known)
                            .await
                            .map_err(|e| error(e.error))?
                    } else {
                        AppendHandle::start_sync_fixture(
                            prepared,
                            self.io.clone(),
                            Some(known),
                            // Bootstrap is group1, ACK prefill group2; preserve
                            // this gate for the actual ENOSPC write in group3.
                            if stage == super::tests::produce_tests::ProduceHoldStage::Enospc {
                                3
                            } else {
                                2
                            },
                            gate,
                            None,
                        )
                        .await
                        .map_err(|e| error(e.error))?
                    }
                } else {
                    AppendHandle::start_known(prepared, self.io.clone(), known)
                        .await
                        .map_err(|e| error(e.error))?
                };
                #[cfg(not(test))]
                let handle = AppendHandle::start_known(prepared, self.io.clone(), known)
                    .await
                    .map_err(|e| error(e.error))?;
                handle.ready().await.map_err(error)?;
                #[cfg(test)]
                super::tests::native_fixture(&self.ctx, &handle, &binding, false).await?;
                let evidence = handle.startup_evidence().map_err(error)?;
                entry.handle = Some(handle);
                Ok(Response::Ready(evidence))
            }
            Request::Recover {
                receipt,
                config,
                boot,
            } => {
                let intent = *receipt.intent();
                let epoch = receipt.epoch();
                let root = receipt.creation.root.try_clone().map_err(error)?;
                let (route, owner) = self.bind(
                    intent,
                    root.try_clone().map_err(error)?,
                    epoch,
                    boot,
                    config,
                    AuthorityLifecycle::Active,
                )?;
                let grant = EpochGrant::catalog(&owner, receipt).map_err(error)?;
                let known = KnownProducerAuthority::catalog(
                    &owner,
                    self.producers
                        .as_ref()
                        .ok_or_else(|| error("missing producer authority"))?
                        .clone(),
                )
                .map_err(error)?;
                let opened = self.io.root_directory(&root).map_err(error)?;
                let directory_root = opened
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(opened);
                let name = crate::storage::preparation_directory(&intent);
                let name = std::str::from_utf8(&name).expect("canonical ASCII directory");
                let opened = self
                    .io
                    .open_descendant_directory(&directory_root, &[name])
                    .map_err(error)?;
                let directory = opened
                    .wait()
                    .map_err(error)?
                    .await
                    .map_err(error)?
                    .map_err(error)?;
                drop(opened);
                let binding = owner.binding().clone();
                let handle = AppendHandle::recover(
                    owner,
                    self.io.clone(),
                    &directory_root,
                    &[name],
                    &directory,
                    RecoveryOrigin {
                        epoch: intent.creation_epoch.get(),
                        broker_time: intent.broker_time,
                    },
                    (grant, known),
                )
                .await
                .map_err(error)?;
                handle.ready().await.map_err(error)?;
                #[cfg(test)]
                super::tests::native_fixture(&self.ctx, &handle, &binding, true).await?;
                let evidence = handle.startup_evidence().map_err(error)?;
                self.entries.push(Entry {
                    _route: route,
                    binding,
                    identity: intent.identity,
                    boot,
                    partition: intent.identity.partition,
                    prepared: None,
                    handle: Some(handle),
                    #[cfg(test)]
                    validation_gate: None,
                });
                Ok(Response::Ready(evidence))
            }
        }
    }
}

struct PaidFuture<F> {
    future: F,
    _credit: Lease,
}
impl<F: std::future::Future> std::future::Future for PaidFuture<F> {
    type Output = F::Output;
    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<Self::Output> {
        // SAFETY: the boxed backing never moves after pinning; future is not
        // exposed or replaced and remains pinned through its destructor.
        unsafe { self.map_unchecked_mut(|s| &mut s.future) }.poll(cx)
    }
}
#[inline(never)]
fn paid_pin<F>(
    future: F,
    budget: &crate::resources::Budget,
) -> Result<std::pin::Pin<Box<PaidFuture<F>>>, WorkerError> {
    let layout = std::alloc::Layout::new::<PaidFuture<F>>();
    let credit = budget
        .try_reserve(Capacity::new(layout.size() as u64, 1))
        .map_err(error)?;
    // SAFETY: layout is exact and nonzero (the Lease is nonempty). Null is
    // checked before initialization; Box takes the identical global allocation.
    let pointer = unsafe { std::alloc::alloc(layout) }.cast::<PaidFuture<F>>();
    if pointer.is_null() {
        return Err(error("startup future allocation pressure"));
    }
    // SAFETY: unique aligned storage has space for the complete funded value.
    unsafe {
        pointer.write(PaidFuture {
            future,
            _credit: credit,
        });
        Ok(std::pin::Pin::new_unchecked(Box::from_raw(pointer)))
    }
}

fn native_error(error: crate::codec::native::NativeError) -> i32 {
    use crate::codec::native::NativeError;
    match error {
        NativeError::Limit => 10,
        NativeError::Attributes => 43,
        _ => 2,
    }
}
fn storage_error(error: crate::storage::StorageError) -> i32 {
    use crate::storage::StorageError;
    match error {
        StorageError::Pressure(_) => 89,
        StorageError::UnknownProducer => 59,
        StorageError::Closed => 5,
        StorageError::Config => 10,
        StorageError::Cpu(crate::cpu::CpuFailure::InvalidInput) => 2,
        StorageError::Cpu(crate::cpu::CpuFailure::Pressure) => 89,
        _ => 56,
    }
}
fn append_error(error: crate::storage::append::AppendError) -> i32 {
    use crate::storage::{append::AppendError, reducer::ReducerError};
    match error {
        AppendError::Reducer(ReducerError::Sequence) => 45,
        AppendError::Reducer(ReducerError::Epoch) => 47,
        AppendError::Reducer(ReducerError::Pressure | ReducerError::Busy)
        | AppendError::Cpu(crate::cpu::CpuFailure::Pressure) => 89,
        AppendError::Expired => 7,
        AppendError::Pressure => 89,
        AppendError::NotReady | AppendError::Closed => 5,
        AppendError::Ownership(e) => storage_error(e),
        _ => 56,
    }
}

struct ProduceTerminal(Result<crate::storage::append::AppendTicket, i32>);
impl std::future::Future for ProduceTerminal {
    type Output = Result<u64, i32>;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Self::Output> {
        match &mut self.0 {
            Err(code) => Poll::Ready(Err(*code)),
            Ok(ticket) => std::pin::Pin::new(ticket).poll(cx).map(|r| {
                let committed = r.map_err(|e| append_error(e.error))?;
                u64::try_from(committed.base_offset).map_err(|_| 56)
            }),
        }
    }
}
