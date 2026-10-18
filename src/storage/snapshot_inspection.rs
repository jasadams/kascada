//! Read-only immutable snapshot qualification. No resume or Serving authority.
use super::{AdmissionScope, PartitionOwner, StorageError};
#[cfg(test)]
use crate::buffer::OwnedBuffer;
use crate::{
    buffer::{BufferError, SharedBuffer},
    codec::{
        CodecError,
        envelope::{SnapshotHeader, SnapshotKind},
        state::RecordKind,
    },
    cpu::{CpuFailure, CpuValue, CpuWork},
    io::{FileHandle, FileIdentity, FileMetadata, IoAdapter, IoError},
    resources::{Capacity, Lease, Pool, ReserveError},
    runtime::ShardContext,
};
use std::{mem::size_of, rc::Rc};

#[derive(Debug)]
pub(crate) enum InspectionError {
    Ownership(StorageError),
    Io(IoError),
    Cpu(CpuFailure),
    Codec(CodecError),
    Buffer(BufferError),
    Pressure(ReserveError),
    Damage,
}

pub(crate) struct SnapshotInspection {
    ctx: ShardContext,
    io: Rc<IoAdapter>,
    file: FileHandle,
    identity: FileIdentity,
    scope: AdmissionScope,
    kind: SnapshotKind,
    record: RecordKind,
    _representation: Lease,
}
/// Original bytes and exact source binding only. This grants no mutation rights.
pub(crate) struct QualifiedSnapshot {
    bytes: SharedBuffer,
    identity: FileIdentity,
    scope: AdmissionScope,
    metadata: FileMetadata,
    header: SnapshotHeader,
    sha256: [u8; 32],
    _representation: Lease,
}
impl SnapshotInspection {
    pub(crate) fn prepare(
        owner: &PartitionOwner,
        io: Rc<IoAdapter>,
        file: &FileHandle,
        kind: SnapshotKind,
    ) -> Result<Self, InspectionError> {
        owner.verify_storage().map_err(InspectionError::Ownership)?;
        let record = match kind {
            SnapshotKind::State => RecordKind::PartitionState,
            SnapshotKind::Checkpoint => RecordKind::Checkpoint,
            SnapshotKind::Index => return Err(InspectionError::Damage),
        };
        let ctx = owner.context().clone();
        let representation = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<Self>() + size_of::<QualifiedSnapshot>()) as u64,
                1,
            ))
            .map_err(InspectionError::Pressure)?;
        let scope = owner.admit_storage(0).map_err(InspectionError::Ownership)?;
        let file = file.try_clone().map_err(InspectionError::Io)?;
        let identity = file.identity().map_err(InspectionError::Io)?;
        identity.validate_owner(&ctx).map_err(InspectionError::Io)?;
        if identity.root() != Some(owner.root().identity()) {
            return Err(InspectionError::Damage);
        }
        Ok(Self {
            ctx,
            io,
            file,
            identity,
            scope,
            kind,
            record,
            _representation: representation,
        })
    }
    pub(crate) async fn inspect(self) -> Result<QualifiedSnapshot, InspectionError> {
        self.scope
            .validate_accepted(&self.ctx)
            .map_err(InspectionError::Cpu)?;
        let receipt = self
            .io
            .file_metadata(&self.file)
            .map_err(InspectionError::Io)?;
        let metadata = receipt
            .wait()
            .map_err(InspectionError::Io)?
            .await
            .map_err(InspectionError::Io)?
            .map_err(InspectionError::Io)?;
        receipt
            .validate_owner(&self.ctx)
            .map_err(InspectionError::Io)?;
        drop(receipt);
        let maximum = self.ctx.config().raw().limits.snapshot_staging_bytes;
        if metadata.links != 1
            || metadata.length < 112
            || metadata.length > maximum.checked_add(112).ok_or(InspectionError::Damage)?
        {
            return Err(InspectionError::Damage);
        }
        let length = usize::try_from(metadata.length).map_err(|_| InspectionError::Damage)?;
        let mut initialization = crate::buffer::BufferInitialization::prepare(
            self.ctx.memory().pool(Pool::Checkpoint),
            length,
        )
        .map_err(InspectionError::Buffer)?;
        while !initialization.step(65536) {
            super::source_replay::turn().await;
        }
        let buffer = initialization
            .finish()
            .map_err(|_| InspectionError::Damage)?;
        let receipt = self
            .io
            .prepare_read_at(&self.file, buffer, 0)
            .map_err(|(_, e)| InspectionError::Io(e))?
            .execute();
        let completed = receipt
            .wait()
            .map_err(InspectionError::Io)?
            .await
            .map_err(InspectionError::Io)?;
        receipt
            .validate_owner(&self.ctx)
            .map_err(InspectionError::Io)?;
        drop(receipt);
        completed
            .result
            .map_err(|e| InspectionError::Io(IoError::System(e)))?;
        if completed.bytes_completed != length || completed.buffer.as_slice().len() != length {
            return Err(InspectionError::Damage);
        }
        self.scope
            .validate_accepted(&self.ctx)
            .map_err(InspectionError::Cpu)?;
        let header = SnapshotHeader::decode_for(
            &completed.buffer.as_slice()[..112],
            maximum,
            self.scope.identity(),
            self.kind,
        )
        .map_err(InspectionError::Codec)?;
        if header.payload_length.checked_add(112) != Some(metadata.length) {
            return Err(InspectionError::Damage);
        }
        let bytes = completed
            .buffer
            .try_share(self.ctx.memory().pool(Pool::Checkpoint))
            .map_err(|(_, e)| InspectionError::Buffer(e))?;
        let checksum = self
            .ctx
            .cpu()
            .submit(
                &self.ctx,
                CpuWork::Checksum {
                    input: bytes.try_clone().map_err(InspectionError::Buffer)?,
                    range: 112..length,
                },
            )
            .map_err(|(_, e)| InspectionError::Cpu(e))?;
        let checksum = checksum
            .await
            .into_value(&self.ctx)
            .map_err(InspectionError::Cpu)?;
        match checksum {
            CpuValue::Checksum(crc) if crc == header.payload_crc => {}
            CpuValue::Failed(e) => return Err(InspectionError::Cpu(e)),
            _ => return Err(InspectionError::Codec(CodecError::Checksum)),
        }
        let shape = self
            .ctx
            .cpu()
            .submit(
                &self.ctx,
                CpuWork::ValidateState {
                    input: bytes.try_clone().map_err(InspectionError::Buffer)?,
                    range: 112..length,
                    kind: self.record,
                    nested: false,
                },
            )
            .map_err(|(_, e)| InspectionError::Cpu(e))?;
        match shape
            .await
            .into_value(&self.ctx)
            .map_err(InspectionError::Cpu)?
        {
            CpuValue::State(Ok(record)) if record == self.record => {}
            CpuValue::State(Err(e)) => return Err(InspectionError::Codec(e)),
            CpuValue::Failed(e) => return Err(InspectionError::Cpu(e)),
            _ => return Err(InspectionError::Damage),
        }
        let digest = self
            .ctx
            .cpu()
            .submit(
                &self.ctx,
                CpuWork::Digest {
                    input: bytes.try_clone().map_err(InspectionError::Buffer)?,
                    range: 0..length,
                },
            )
            .map_err(|(_, e)| InspectionError::Cpu(e))?;
        let sha256 = match digest
            .await
            .into_value(&self.ctx)
            .map_err(InspectionError::Cpu)?
        {
            CpuValue::Digests(d) => d.sha256,
            CpuValue::Failed(e) => return Err(InspectionError::Cpu(e)),
            _ => return Err(InspectionError::Damage),
        };
        self.scope
            .validate_accepted(&self.ctx)
            .map_err(InspectionError::Cpu)?;
        if !self.file.matches_identity(&self.identity) {
            return Err(InspectionError::Damage);
        }
        Ok(QualifiedSnapshot {
            bytes,
            identity: self.identity,
            scope: self.scope,
            metadata,
            header,
            sha256,
            _representation: self._representation,
        })
    }
}
impl QualifiedSnapshot {
    /// Exact original FileCore only; contents or inode equality cannot substitute
    /// a different custody instance. Current named-path binding is separate.
    pub(crate) fn identity_pin(&self) -> Result<FileIdentity, InspectionError> {
        self.identity.try_clone().map_err(InspectionError::Io)
    }
    pub(crate) fn matches_identity(&self, identity: &FileIdentity) -> bool {
        self.identity.matches(identity)
    }
    pub(crate) fn matches_file(&self, file: &FileHandle) -> bool {
        file.matches_identity(&self.identity)
    }
    pub(crate) fn validate(&self, owner: &PartitionOwner) -> Result<(), InspectionError> {
        owner
            .verify_storage_accepted()
            .map_err(InspectionError::Ownership)?;
        self.scope
            .validate_accepted(owner.context())
            .map_err(InspectionError::Cpu)?;
        self.identity
            .validate_owner(owner.context())
            .map_err(InspectionError::Io)?;
        if !self.scope.same(owner.validation_scope()) {
            return Err(InspectionError::Damage);
        }
        Ok(())
    }
    pub(crate) fn bytes_pin(&self) -> Result<SharedBuffer, InspectionError> {
        self.bytes.try_clone().map_err(InspectionError::Buffer)
    }
    pub(crate) fn bytes(&self) -> &[u8] {
        self.bytes.as_slice()
    }
    pub(crate) fn header(&self) -> SnapshotHeader {
        self.header
    }
    pub(crate) fn sha256(&self) -> [u8; 32] {
        self.sha256
    }
    pub(crate) fn metadata(&self) -> FileMetadata {
        self.metadata
    }
}

#[cfg(test)]
mod tests;
