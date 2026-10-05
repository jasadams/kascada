//! Startup-held canonical file-helper tails, distinct from opcode/session custody.
//! The N-record bound requires adapter-only file submission and retained Job
//! obligations. Arbitrary direct Runtime submit/Asyncify and network fallbacks are
//! outside this envelope; existing polling Ready-cancellation storage is separate.
use crate::resources::{Capacity, Lease, MemoryBudgets, Pool, ReserveError};
use compio::driver::Proactor;
use std::mem::size_of;

// Pinned flume 0.12.0 Shared/Chan metadata: three deque descriptors, optional
// sending descriptor, lock, atomics and Arc header. Blocking completion sends
// are unbounded/nonwaiting; owner receive is try_recv, so no waiter Hook heaps.
// This is a conservative requested-layout envelope, not allocator/RSS overhead.
const CHANNEL_METADATA_BYTES: usize = 512;

pub(super) fn prepare(
    memory: &MemoryBudgets,
    file_jobs: usize,
    helpers: usize,
) -> Result<Lease, ReserveError> {
    // AsyncifyPool has exactly helpers running + helpers queued boxed jobs.
    let boxes = helpers.checked_mul(2).ok_or(ReserveError::Impossible)?;
    // VecDeque's minimum non-ZST capacity is at most eight on the pinned
    // toolchain. Reserve old + replacement capacity during growth, not only len.
    let records = file_jobs
        .max(8)
        .checked_mul(3)
        .ok_or(ReserveError::Impossible)?;
    let bytes = boxes
        .checked_mul(Proactor::blocking_job_allocation_bytes())
        .and_then(|n| {
            records
                .checked_mul(Proactor::blocking_completion_record_bytes())
                .and_then(|r| n.checked_add(r))
        })
        .and_then(|n| n.checked_add(CHANNEL_METADATA_BYTES))
        .and_then(|n| n.checked_add(size_of::<Lease>()))
        .ok_or(ReserveError::Impossible)?;
    // Max boxed allocations, two overlapping queue backings, channel backing,
    // and the fixed sender/receiver + at most one sender per boxed helper.
    let items = boxes
        .checked_mul(2)
        .and_then(|n| n.checked_add(5))
        .ok_or(ReserveError::Impossible)?;
    memory.pool(Pool::Native).try_reserve(Capacity::new(
        u64::try_from(bytes).map_err(|_| ReserveError::Impossible)?,
        u64::try_from(items).map_err(|_| ReserveError::Impossible)?,
    ))
}
