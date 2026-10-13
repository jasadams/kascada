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
    prepared: Option<PreparedPartition>,
    handle: Option<AppendHandle>,
}
pub(super) struct Owner {
    ctx: ShardContext,
    pub(super) io: Rc<IoAdapter>,
    entries: Vec<Entry>,
    _credit: Lease,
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
            _credit: credit,
        })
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
                    partition: intent.identity.partition,
                    prepared: Some(prepared),
                    handle: None,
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
                #[cfg(test)]
                let binding = prepared.owner().binding().clone();
                let handle = AppendHandle::start(prepared, self.io.clone())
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
                // Producer identity and API activation remain a separate slice.
                let known = KnownProducerAuthority::empty(&owner).map_err(error)?;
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
                    partition: intent.identity.partition,
                    prepared: None,
                    handle: Some(handle),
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
