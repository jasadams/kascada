//! One bounded snapshot image kernel shared by checkpoint and roll plans.
use super::*;
use crate::codec::{
    envelope::{SnapshotHeader, SnapshotKind, StorageIdentity},
    storage_encode as enc,
};
use sha2::{Digest, Sha256};
pub(super) struct SnapshotImage {
    pub identity: StorageIdentity,
    pub kind: SnapshotKind,
    pub revision: u64,
}
pub(super) struct ImageStep {
    pub bytes: usize,
    pub cells: usize,
    pub done: bool,
    pub hash: Option<[u8; 32]>,
}
pub(super) struct ImageKernel {
    continuation: enc::Continuation,
    index: usize,
    crc: u32,
    sha: Sha256,
}
impl Default for ImageKernel {
    fn default() -> Self {
        Self {
            continuation: enc::Continuation::default(),
            index: 0,
            crc: 0,
            sha: Sha256::new(),
        }
    }
}
impl ImageKernel {
    #[allow(clippy::too_many_arguments)]
    pub fn step(
        &mut self,
        phase: usize,
        payload: Option<&enc::Plan<'_>>,
        image: SnapshotImage,
        buffer: &mut [u8],
        limits: StateLimits,
        bytes: usize,
        cells: usize,
    ) -> Result<ImageStep, CpuFailure> {
        if bytes == 0 || cells == 0 || buffer.len() < 112 {
            return Err(CpuFailure::InvalidInput);
        }
        let mut result = ImageStep {
            bytes: 0,
            cells: 0,
            done: false,
            hash: None,
        };
        match phase {
            0 => {
                let before = (self.continuation.position(), self.continuation.cells());
                result.done = payload
                    .ok_or(CpuFailure::InvalidInput)?
                    .step_owned_bounded(&mut buffer[112..], &mut self.continuation, bytes, cells)
                    .map_err(|_| CpuFailure::InvalidInput)?;
                result.bytes = self.continuation.position() - before.0;
                result.cells = self.continuation.cells() - before.1;
                if result.done {
                    self.continuation = enc::Continuation::default();
                    self.index = 0;
                    self.crc = 0;
                }
            }
            1 => {
                let end = self.index.saturating_add(bytes).min(buffer.len() - 112);
                self.crc = crc32c::crc32c_append(self.crc, &buffer[112 + self.index..112 + end]);
                result.bytes = end - self.index;
                self.index = end;
                result.done = end == buffer.len() - 112;
                if result.done {
                    self.index = 0;
                }
            }
            2 => {
                if bytes < 112 {
                    return Err(CpuFailure::InvalidInput);
                }
                let mut header = [0; 112];
                SnapshotHeader {
                    kind: image.kind,
                    identity: image.identity,
                    revision: image.revision,
                    payload_length: (buffer.len() - 112) as u64,
                    payload_crc: self.crc,
                }
                .encode(&mut header, limits.bytes as u64)
                .map_err(|_| CpuFailure::InvalidInput)?;
                buffer[..112].copy_from_slice(&header);
                result.bytes = 112;
                result.cells = 1;
                result.done = true;
                self.index = 0;
                self.sha = Sha256::new();
            }
            3 => {
                let end = self.index.saturating_add(bytes).min(buffer.len());
                self.sha.update(&buffer[self.index..end]);
                result.bytes = end - self.index;
                self.index = end;
                result.done = end == buffer.len();
                if result.done {
                    result.hash = Some(self.sha.clone().finalize().into());
                    self.index = 0;
                }
            }
            _ => return Err(CpuFailure::InvalidInput),
        }
        Ok(result)
    }
}
pub(super) struct ImageValidation {
    pub bytes: usize,
    pub cells: usize,
    pub yields: usize,
    pub peaks: (usize, usize),
    pub result: Result<(), CpuFailure>,
}
pub(super) fn validate_image(
    buffer: &[u8],
    kind: RecordKind,
    limits: StateLimits,
    workspace: &mut [u8],
    bytes: usize,
    cells: usize,
) -> ImageValidation {
    let mut report = ImageValidation {
        bytes: 0,
        cells: 0,
        yields: 0,
        peaks: (0, 0),
        result: Ok(()),
    };
    report.result = (|| {
        let mut validator = RecordRef::payload(kind, &buffer[112..])
            .validator(limits, workspace)
            .map_err(|_| CpuFailure::InvalidInput)?;
        loop {
            let p = validator
                .step(cells.min(128), bytes.min(65536))
                .map_err(|_| CpuFailure::InvalidInput)?;
            report.bytes += p.bytes;
            report.cells += p.items;
            report.peaks.0 = report.peaks.0.max(p.bytes);
            report.peaks.1 = report.peaks.1.max(p.items);
            if p.done {
                break;
            }
            report.yields += 1;
            thread::yield_now();
        }
        validator.finish().map_err(|_| CpuFailure::InvalidInput)?;
        Ok(())
    })();
    report
}
