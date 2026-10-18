//! Genesis-only coordinator projection, owned by the canonical source reader.
use super::{ReplayError, Result, turn};
use crate::{
    codec::envelope::CommitSeal,
    coordinator::owner::{AppendBinding, Coordinates, Owner, Step},
    cpu::{CpuValue, CpuWork, ValidatedNative},
    runtime::ShardContext,
};

// Exact-size box credit pays these fixed slots independently of SourceReplay.
// Source backing stays paid by its buffer; descriptor caches grant no authority.
pub(super) struct CoordinatorReplay {
    state: Box<State>,
    _credit: crate::resources::Lease,
}
struct State {
    owner: Owner,
    proofs: [Option<(ValidatedNative, u64)>; 32],
    len: usize,
}
impl CoordinatorReplay {
    pub(super) fn prepare(ctx: &ShardContext) -> Result<Self> {
        let credit = ctx
            .memory()
            .pool(crate::resources::Pool::Checkpoint)
            .try_reserve(crate::resources::Capacity::new(
                (std::mem::size_of::<State>() + std::mem::size_of::<Self>()) as u64,
                1,
            ))
            .map_err(ReplayError::Pressure)?;
        let owner = Owner::prepare(ctx).map_err(codec)?;
        let layout = std::alloc::Layout::new::<State>();
        // SAFETY: exact nonzero allocation is reserved above; null retains all
        // local ownership, including retirement of the already prepared owner.
        let pointer = unsafe { std::alloc::alloc(layout) }.cast::<State>();
        if pointer.is_null() {
            return Err(ReplayError::Pressure(
                crate::resources::ReserveError::Exhausted,
            ));
        }
        // SAFETY: aligned uniquely owned allocation, initialized exactly once;
        // Box uses the identical allocator/layout and keeps the credit to Drop.
        let state = unsafe {
            pointer.write(State {
                owner,
                proofs: std::array::from_fn(|_| None),
                len: 0,
            });
            Box::from_raw(pointer)
        };
        Ok(Self {
            state,
            _credit: credit,
        })
    }
    pub(super) async fn restore(
        &mut self,
        ctx: &ShardContext,
        owner: &crate::storage::PartitionOwner,
        snapshot: &crate::storage::snapshot_inspection::QualifiedSnapshot,
    ) -> Result<()> {
        use crate::codec::state::{Limits, RecordKind, RecordRef, ValueRef};
        snapshot.validate(owner).map_err(|_| ReplayError::Damage)?;
        let bytes = snapshot.bytes();
        let record = RecordRef::payload(RecordKind::Checkpoint, &bytes[112..]);
        let limits = Limits {
            bytes: bytes.len(),
            ..Limits::default()
        };
        let ValueRef::CoordinatorSnapshot(payload) = record.field(6, limits).map_err(codec)? else {
            return Err(ReplayError::Damage);
        };
        if payload.is_empty() {
            if !matches!(record.field(2, limits).map_err(codec)?, ValueRef::I64(0)) {
                return Err(ReplayError::Damage);
            }
            return Ok(());
        }
        let start = payload.as_ptr() as usize - bytes.as_ptr() as usize;
        let input = snapshot.bytes_pin().map_err(|_| ReplayError::Damage)?;
        let role = owner
            .coordinator_role()
            .map_err(|_| ReplayError::Damage)?
            .ok_or(ReplayError::Damage)?;
        let mut cursor = self
            .state
            .owner
            .snapshot_restore(input, start..start + payload.len(), role)
            .map_err(codec)?;
        while !cursor.step(ctx).map_err(codec)? {
            turn().await;
        }
        self.state
            .owner
            .finish_snapshot_restore(cursor)
            .map_err(codec)
    }
    pub(super) async fn native(
        &mut self,
        ctx: &ShardContext,
        proof: ValidatedNative,
        ordinal: u64,
    ) -> Result<()> {
        if self.state.len == self.state.proofs.len() {
            return Err(ReplayError::Damage);
        }
        let receipt = ctx
            .cpu()
            .submit(ctx, CpuWork::QualifyStoredCoordinator { native: proof })
            .map_err(|(_, e)| ReplayError::Cpu(e))?;
        let proof = match receipt.await.into_value(ctx).map_err(ReplayError::Cpu)? {
            CpuValue::CoordinatorNative(Ok(proof)) => proof.native,
            CpuValue::CoordinatorNative(Err(e)) => return Err(codec(e)),
            CpuValue::Failed(e) => return Err(ReplayError::Cpu(e)),
            _ => return Err(ReplayError::Damage),
        };
        self.state.proofs[self.state.len] = Some((proof, ordinal));
        self.state.len += 1;
        #[cfg(test)]
        if self.state.len == 32 {
            pause(1).await;
        }
        Ok(())
    }
    pub(super) async fn seal(
        &mut self,
        ctx: &ShardContext,
        generation: u64,
        seal: CommitSeal,
        apply: bool,
    ) -> Result<()> {
        if !apply {
            self.discard_tail().await;
            return Ok(());
        }
        for index in 0..self.state.len {
            let (proof, ordinal) = self.state.proofs[index].take().ok_or(ReplayError::Damage)?;
            let offset = i64::from_be_bytes(proof.source()[..8].try_into().unwrap());
            let frame: usize = ordinal
                .checked_sub(seal.first_frame_ordinal)
                .ok_or(ReplayError::Damage)?
                .try_into()
                .map_err(|_| ReplayError::Damage)?;
            if frame >= seal.data_frame_count as usize
                || offset < seal.previous_c
                || offset >= seal.next_c
            {
                return Err(ReplayError::Damage);
            }
            let binding =
                AppendBinding::capture(&proof, generation, seal.group_sequence, frame, offset)
                    .map_err(codec)?;
            let mut cursor = self.state.owner.begin_replay(&proof).map_err(codec)?;
            let candidate = loop {
                match cursor.step(ctx).map_err(codec)? {
                    Step::Pending(next) => {
                        cursor = next;
                        turn().await;
                    }
                    Step::Ready(candidate) => break candidate,
                }
            };
            let prepared = self.state.owner.admit(candidate, binding).map_err(codec)?;
            // Reconstruct source binding independently after the reducer finished.
            let binding =
                AppendBinding::capture(&proof, generation, seal.group_sequence, frame, offset)
                    .map_err(codec)?;
            self.state
                .owner
                .publish(
                    prepared,
                    Coordinates {
                        source_generation: generation,
                        group_sequence: seal.group_sequence,
                        seal_end: seal.seal_end,
                        command_offset: offset,
                        seal_c: seal.next_c,
                    },
                    binding,
                )
                .map_err(codec)?;
            #[cfg(test)]
            if index == 0 {
                pause(2).await;
            }
            // Allow old root retirement before another bounded command build.
            turn().await;
        }
        self.state.len = 0;
        Ok(())
    }
    pub(super) async fn discard_tail(&mut self) {
        for index in 0..self.state.len {
            drop(self.state.proofs[index].take());
            turn().await;
        }
        self.state.len = 0;
    }
    pub(super) fn finish(self) -> Result<Owner> {
        if self.state.len != 0 {
            return Err(ReplayError::Damage);
        }
        Ok(self.state.owner)
    }
}

fn codec(error: crate::codec::CodecError) -> ReplayError {
    match error {
        crate::codec::CodecError::Pressure => {
            ReplayError::Pressure(crate::resources::ReserveError::Exhausted)
        }
        error => ReplayError::Codec(error),
    }
}
#[cfg(test)]
async fn pause(stage: u8) {
    if super::COORDINATOR_PAUSE.with(|value| value.get() == stage) {
        super::COORDINATOR_PAUSE.with(|value| value.set(stage + 2));
        std::future::pending::<()>().await;
    }
}
