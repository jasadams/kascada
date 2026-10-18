//! Preaccepted immutable piece writes and same-file fdatasync. No commit authority.
use super::*;
use crate::{
    cpu::FramedGroup,
    storage::{AdmissionScope, root::RootLease},
};

// AdmissionScope retains its exact rooted ScopeBacking through physical completion.
// A separate RootLease would duplicate that same immutable lifetime pin.
struct Binding {
    identity: FileIdentity,
    scope: AdmissionScope,
    start: u64,
    extent: u64,
    growth: Option<Lease>,
}
struct Ready {
    payload: Option<Payload>,
    cancelled: bool,
    waker: Option<Waker>,
}
struct Payload {
    binding: Binding,
    group: FramedGroup,
    #[cfg(test)]
    hooks: Option<tests::Hooks>,
}
pub(crate) struct AppendPartsBuilder {
    io: Rc<IoAdapter>,
    ready: Rc<RefCell<Ready>>,
    binding: Option<Binding>,
    receipt: Option<Receipt<AppendPartsCompletion>>,
}
pub(crate) struct AppendPartsPermit {
    builder: AppendPartsBuilder,
    group: FramedGroup,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AppendPartsStage {
    Binding,
    Write { piece: usize },
    Synchronization,
}
pub(crate) struct AppendPartsCompletion {
    pub(crate) group: FramedGroup,
    pub(crate) identity: FileIdentity,
    pub(crate) bytes_completed: usize,
    pub(crate) failed_stage: Option<AppendPartsStage>,
    pub(crate) result: std::io::Result<()>,
    _handle: FileHandle,
    _scope: AdmissionScope,
    _layout: Lease,
}
impl IoAdapter {
    #[allow(clippy::result_large_err)]
    pub(crate) fn preclaim_append_parts(
        self: &Rc<Self>,
        file: &FileHandle,
        root: &RootLease,
        scope: AdmissionScope,
        start: u64,
    ) -> Result<AppendPartsBuilder, (AdmissionScope, IoError)> {
        let resources = (|| {
            scope.validate(&self.ctx).map_err(|_| IoError::StaleOwner)?;
            root.validate(&self.ctx)?;
            file.validate(self)?;
            if start < 160 || start > i64::MAX as u64 - 104 {
                return Err(IoError::Invalid);
            }
            let identity = file.identity()?;
            if identity.root() != Some(root.identity()) || scope.root_inode() != root.identity() {
                return Err(IoError::Invalid);
            }
            let layout = self
                .ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(
                    (size_of::<AppendPartsBuilder>()
                        + size_of::<AppendPartsPermit>()
                        + size_of::<AppendPartsCompletion>()
                        + size_of::<ReadonlyGroup>()
                        + size_of::<RefCell<Ready>>()
                        + 2 * size_of::<usize>()) as u64,
                    1,
                ))?;
            let prepared = self.prepare(self.reserve(104, true)?)?;
            let handle = file.try_clone()?;
            let waiter = self.ctx.file_helpers().capacity_waiter()?;
            Ok::<_, IoError>((identity, layout, prepared, handle, waiter))
        })();
        let (identity, layout, prepared, handle, waiter) = match resources {
            Ok(r) => r,
            Err(error) => return Err((scope, error)),
        };
        let ready = Rc::new(RefCell::new(Ready {
            payload: None,
            cancelled: false,
            waker: None,
        }));
        let task_ready = ready.clone();
        let Prepared {
            mut job,
            completion,
            output,
        } = prepared;
        let permit = job.permit.take().expect("preaccepted append task");
        let guard = TerminalGuard { output };
        // The task and all executor allocations exist before collection. A parked
        // collector occupies its admitted ready slot, never the physical FIFO.
        let work = async move {
            let payload = wait_ready(task_ready).await;
            if let Some(Payload {
                mut binding,
                group,
                #[cfg(test)]
                hooks,
            }) = payload
            {
                if let Some(growth) = binding.growth.take() {
                    job._local
                        .try_merge(growth)
                        .expect("same checked append extent budget");
                }
                {
                    let mut queue = job.adapter.lanes.queue.borrow_mut();
                    queue.push_back(job.slot);
                    job.adapter
                        .lanes
                        .queued_high_water
                        .set(job.adapter.lanes.queued_high_water.get().max(queue.len()));
                }
                #[cfg(test)]
                if let Some(gate) = hooks.as_ref().and_then(|h| h.sync_gate.as_ref()) {
                    gate.boundary(0);
                }
                let _lane = lane(job.adapter.lanes.clone(), job.slot).await;
                let _sync_lane = SyncLane::acquire(job.adapter.clone());
                let done = run_parts(
                    &job.adapter.ctx,
                    handle,
                    waiter,
                    layout,
                    binding,
                    group,
                    #[cfg(test)]
                    hooks,
                )
                .await;
                finish_interested(&guard.output, done);
            }
            drop(job);
            Ok(())
        };
        assert!(size_of_val(&work) <= 64 * 1024);
        if let Err((_permit, _work, error)) = permit.launch(work) {
            return Err((scope, IoError::Admission(error)));
        }
        Ok(AppendPartsBuilder {
            io: self.clone(),
            ready,
            binding: Some(Binding {
                identity,
                scope,
                start,
                extent: 104,
                growth: None,
            }),
            receipt: Some(Receipt { completion }),
        })
    }
}
async fn wait_ready(ready: Rc<RefCell<Ready>>) -> Option<Payload> {
    poll_fn(|cx| {
        let mut state = ready.borrow_mut();
        if let Some(payload) = state.payload.take() {
            state.waker = None;
            Poll::Ready(Some(payload))
        } else if state.cancelled {
            state.waker = None;
            Poll::Ready(None)
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    })
    .await
}
impl AppendPartsBuilder {
    fn binding(&self) -> &Binding {
        self.binding.as_ref().expect("unconsumed append builder")
    }
    #[cfg(test)]
    pub(crate) fn extent(&self) -> u64 {
        self.binding().extent
    }
    #[cfg(test)]
    pub(crate) fn identity(&self) -> &FileIdentity {
        &self.binding().identity
    }
    /// Reserve complete frame/companion overhead before canonical collection mutation.
    pub(crate) fn reserve_extent(&mut self, bytes: u64) -> Result<AppendPartsGrowth<'_>, IoError> {
        let binding = self.binding();
        binding
            .scope
            .validate(&self.io.ctx)
            .map_err(|_| IoError::StaleOwner)?;
        if bytes == 0 {
            return Err(IoError::Invalid);
        }
        let end = binding.extent.checked_add(bytes).ok_or(IoError::Invalid)?;
        binding
            .start
            .checked_add(end)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or(IoError::Invalid)?;
        let credit = self.io.local.try_reserve(Capacity::new(bytes, 0))?;
        Ok(AppendPartsGrowth {
            builder: self,
            credit,
            end,
        })
    }
    #[cfg(test)]
    pub(crate) fn grow(&mut self, bytes: u64) -> Result<(), IoError> {
        self.reserve_extent(bytes)?.commit();
        Ok(())
    }
    #[allow(clippy::result_large_err)]
    pub(crate) fn bind(
        self,
        group: FramedGroup,
    ) -> Result<AppendPartsPermit, (Self, FramedGroup, IoError)> {
        let b = self.binding();
        let valid = b.scope.validate_accepted(&self.io.ctx).is_ok()
            && b.identity.validate_owner(&self.io.ctx).is_ok()
            && group.check(&self.io.ctx).is_ok()
            && group.matches_scope(&b.scope)
            && group.context().previous_seal_end == b.start
            && group.image_len() as u64 == b.extent;
        if !valid {
            return Err((self, group, IoError::Invalid));
        }
        Ok(AppendPartsPermit {
            builder: self,
            group,
        })
    }
}
impl Drop for AppendPartsBuilder {
    fn drop(&mut self) {
        if self.binding.is_some() {
            let wake = {
                let mut ready = self.ready.borrow_mut();
                ready.cancelled = true;
                ready.waker.take()
            };
            if let Some(wake) = wake {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake.wake()));
            }
        }
    }
}
/// Dropping an uncommitted extent releases only its never-attempted reservations.
pub(crate) struct AppendPartsGrowth<'a> {
    builder: &'a mut AppendPartsBuilder,
    credit: Lease,
    end: u64,
}
impl AppendPartsGrowth<'_> {
    pub(crate) fn commit(self) {
        let binding = self.builder.binding.as_mut().unwrap();
        match &mut binding.growth {
            Some(held) => held
                .try_merge(self.credit)
                .expect("same checked preaccepted extent budget"),
            None => binding.growth = Some(self.credit),
        }
        binding.extent = self.end;
    }
}
// Complete image remains owned by each suffix opcode. Intentionally no IoBufMut.
struct ReadonlyGroup {
    group: FramedGroup,
    piece: usize,
}
impl IoBuf for ReadonlyGroup {
    fn as_init(&self) -> &[u8] {
        self.group.piece(self.piece).expect("fixed framed piece")
    }
}
impl PositionedBuffer for ReadonlyGroup {
    async fn submit(
        self,
        fd: PositionedSource,
        offset: u64,
        start: usize,
        end: usize,
        write: bool,
    ) -> BufResult<usize, Self> {
        assert!(write, "readonly framed write");
        let BufResult(result, opcode) = compio::runtime::Runtime::current()
            .submit(op::WriteAt::new(fd, offset, self.slice(start..end)))
            .await;
        BufResult(result, opcode.into_inner().into_inner())
    }
}
impl AppendPartsPermit {
    #[cfg(test)]
    pub(crate) fn execute_with_sync_gate(
        self,
        gate: qualification::SyncGate,
    ) -> Receipt<AppendPartsCompletion> {
        self.execute_inner(Some(tests::Hooks {
            first_write: gate.take_first_write(),
            sync_error: gate.take_sync_error(),
            sync_gate: Some(gate),
            ..Default::default()
        }))
    }
    pub(crate) fn execute(self) -> Receipt<AppendPartsCompletion> {
        self.execute_inner(
            #[cfg(test)]
            None,
        )
    }
    fn execute_inner(
        self,
        #[cfg(test)] hooks: Option<tests::Hooks>,
    ) -> Receipt<AppendPartsCompletion> {
        let Self { mut builder, group } = self;
        let binding = builder
            .binding
            .take()
            .expect("linear accepted append binding");
        let receipt = builder.receipt.take().expect("linear append receipt");
        let wake = {
            let mut ready = builder.ready.borrow_mut();
            assert!(
                !ready.cancelled && ready.payload.is_none(),
                "unconsumed ready slot"
            );
            ready.payload = Some(Payload {
                binding,
                group,
                #[cfg(test)]
                hooks,
            });
            ready.waker.take()
        };
        if let Some(wake) = wake {
            wake.wake();
        }
        receipt
    }
}
async fn run_parts(
    ctx: &ShardContext,
    handle: FileHandle,
    mut waiter: CapacityWaiter,
    layout: Lease,
    binding: Binding,
    group: FramedGroup,
    #[cfg(test)] mut hooks: Option<tests::Hooks>,
) -> AppendPartsCompletion {
    let valid = binding.scope.validate_accepted(ctx).is_ok()
        && binding.identity.validate_owner(ctx).is_ok()
        && group.check(ctx).is_ok()
        && group.matches_scope(&binding.scope)
        && std::ptr::eq(
            binding.identity.control.get(),
            handle.core.get().close_control().get(),
        );
    if !valid {
        return AppendPartsCompletion {
            group,
            identity: binding.identity,
            bytes_completed: 0,
            failed_stage: Some(AppendPartsStage::Binding),
            result: Err(std::io::Error::from_raw_os_error(libc::ESTALE)),
            _handle: handle,
            _scope: binding.scope,
            _layout: layout,
        };
    }
    let Binding {
        identity,
        scope,
        start,
        ..
    } = binding;
    #[cfg(test)]
    if let Some(gate) = hooks.as_ref().and_then(|h| h.sync_gate.as_ref()) {
        gate.boundary(1);
        if gate.holds_before_write() {
            gate.wait_release().await;
        }
    }
    let mut view = ReadonlyGroup { group, piece: 0 };
    let mut completed = 0;
    loop {
        let done = transfer_buffer_steps(
            &handle,
            view,
            start + completed as u64,
            true,
            &mut waiter,
            None,
            #[cfg(test)]
            hooks.as_mut().and_then(|h| h.first_write.take()),
        )
        .await;
        view = done.buffer;
        completed += done.bytes_completed;
        if let Err(error) = done.result {
            #[cfg(test)]
            if let Some(gate) = hooks.as_ref().and_then(|h| h.sync_gate.as_ref()) {
                gate.record_error(&error);
            }
            let piece = view.piece;
            return AppendPartsCompletion {
                group: view.group,
                identity,
                bytes_completed: completed,
                failed_stage: Some(AppendPartsStage::Write { piece }),
                result: Err(error),
                _handle: handle,
                _scope: scope,
                _layout: layout,
            };
        }
        view.piece += 1;
        if view.piece == view.group.piece_count() {
            break;
        }
        yield_continuation().await;
    }
    #[cfg(test)]
    if let Some(pause) = hooks.as_mut().and_then(|h| h.before_sync.take()) {
        pause.wait().await;
    }
    #[cfg(test)]
    if let Some(gate) = hooks.as_ref().and_then(|h| h.sync_gate.as_ref()) {
        gate.boundary(2);
        gate.wait_release().await;
        gate.boundary(3);
    }
    #[cfg(test)]
    let result = match hooks.as_mut().and_then(|h| h.sync_error.take()) {
        Some(code) => Err(std::io::Error::from_raw_os_error(code)),
        None => sync_owned(&handle, true, &mut waiter).await,
    };
    #[cfg(not(test))]
    let result = sync_owned(&handle, true, &mut waiter).await;
    #[cfg(test)]
    if let Some(gate) = hooks.as_ref().and_then(|h| h.sync_gate.as_ref()) {
        if let Err(error) = &result {
            gate.record_error(error);
        }
        gate.boundary(4);
    }
    let failed_stage = result
        .as_ref()
        .err()
        .map(|_| AppendPartsStage::Synchronization);
    AppendPartsCompletion {
        group: view.group,
        identity,
        bytes_completed: completed,
        failed_stage,
        result,
        _handle: handle,
        _scope: scope,
        _layout: layout,
    }
}
#[cfg(test)]
pub(crate) mod qualification;
#[cfg(test)]
mod tests;
