//! Fixed semantic staging only; no source, commitment or recovery authority.
use super::reducer::{
    BatchTransition, EpochPoint, EpochReduction, ProducerState, ReducerError, reduce_epoch_start,
    replay_batch, replay_expiry,
};
use crate::codec::{
    envelope::{CommitSeal, PartitionCommand},
    native::NativeSummary,
};

const MAX_FRAMES: usize = 32;
type Result<T> = std::result::Result<T, ReducerError>;

/// Input projection assumption, not a checkpoint or committed-source proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayAnchor {
    pub l: i64,
    pub c: i64,
    pub leader_epoch: i32,
    pub broker_time: i64,
    pub last_epoch: Option<EpochPoint>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerReplayEffect {
    pub producer_id: i64,
    pub after: Option<ProducerState>,
}
pub struct GroupProjection {
    anchor: ReplayAnchor,
    producers: [Option<ProducerReplayEffect>; MAX_FRAMES],
    epochs: [Option<EpochReduction>; MAX_FRAMES],
}
impl GroupProjection {
    pub fn anchor(&self) -> ReplayAnchor {
        self.anchor
    }
    pub fn producers(&self) -> impl Iterator<Item = ProducerReplayEffect> + '_ {
        self.producers.iter().flatten().copied()
    }
    pub fn epochs(&self) -> impl Iterator<Item = EpochReduction> + '_ {
        self.epochs.iter().flatten().copied()
    }
    pub(crate) fn producer_effect(&self, index: usize) -> Option<ProducerReplayEffect> {
        self.producers.get(index).copied().flatten()
    }
    pub(crate) fn epoch_effect(&self, index: usize) -> Option<EpochReduction> {
        self.epochs.get(index).copied().flatten()
    }
}
/// Caller-funded fixed operand. All methods perform at most32 overlay comparisons;
/// actual Native validation and framing/CRC work are separately incremental.
pub struct GroupReplay {
    committed_c: i64,
    staged: ReplayAnchor,
    pending: Option<NativeSummary>,
    producers: [Option<ProducerReplayEffect>; MAX_FRAMES],
    epochs: [Option<EpochReduction>; MAX_FRAMES],
    producer_count: usize,
    epoch_count: usize,
    frames: usize,
    limit: usize,
    failed: bool,
    structural: bool,
}
impl GroupReplay {
    pub fn new(anchor: ReplayAnchor, frame_limit: usize) -> Result<Self> {
        if anchor.l < 0
            || anchor.c < anchor.l
            || anchor.leader_epoch < 0
            || anchor.broker_time < 0
            || !(1..=MAX_FRAMES).contains(&frame_limit)
            || anchor.last_epoch.is_some_and(|p| {
                p.epoch != anchor.leader_epoch || p.start < 0 || p.start > anchor.c
            })
        {
            return Err(ReducerError::Invalid);
        }
        Ok(Self {
            committed_c: anchor.c,
            staged: anchor,
            pending: None,
            producers: [None; MAX_FRAMES],
            epochs: [None; MAX_FRAMES],
            producer_count: 0,
            epoch_count: 0,
            frames: 0,
            limit: frame_limit,
            failed: false,
            structural: false,
        })
    }
    /// Validate retained groups without resurrecting pre-checkpoint producers.
    pub(crate) fn structural(anchor: ReplayAnchor, frame_limit: usize) -> Result<Self> {
        let mut group = Self::new(anchor, frame_limit)?;
        group.structural = true;
        Ok(group)
    }
    fn begin(&mut self) -> Result<()> {
        if self.failed {
            return Err(ReducerError::Offline);
        }
        self.failed = true;
        if self.frames == self.limit {
            return Err(ReducerError::Pressure);
        }
        Ok(())
    }
    fn accept(&mut self) {
        self.frames += 1;
        self.failed = false;
    }
    /// Summary must describe the exact immutable frame verified by the reader.
    pub fn native(&mut self, summary: &NativeSummary) -> Result<()> {
        self.begin()?;
        if self.pending.is_some()
            || (!self.structural && self.staged.last_epoch.is_none())
            || summary.stored_position() != Some((self.staged.c, self.staged.leader_epoch))
        {
            return Err(ReducerError::Invalid);
        }
        self.staged.c = self
            .staged
            .c
            .checked_add(i64::from(summary.records()))
            .ok_or(ReducerError::Overflow)?;
        if summary.producer_id() >= 0 {
            self.pending = Some(*summary);
        }
        self.accept();
        Ok(())
    }
    fn state(&self, pid: i64, base: Option<ProducerState>) -> Result<Option<ProducerState>> {
        if let Some(effect) = self.producers[..self.producer_count]
            .iter()
            .rev()
            .flatten()
            .find(|e| e.producer_id == pid)
        {
            return Ok(effect.after);
        }
        if base.is_some_and(|p| p.producer_id != pid) {
            return Err(ReducerError::Invalid);
        }
        Ok(base)
    }
    pub fn command(
        &mut self,
        command: PartitionCommand,
        base: Option<ProducerState>,
    ) -> Result<()> {
        self.begin()?;
        command.validate().map_err(|_| ReducerError::Invalid)?;
        if let Some(native) = self.pending {
            let PartitionCommand::ProducerActivity {
                assigned_broker_time_ms,
                ..
            } = command
            else {
                return Err(ReducerError::Invalid);
            };
            if assigned_broker_time_ms < self.staged.broker_time {
                return Err(ReducerError::Invalid);
            }
            let pid = native.producer_id();
            let (offset, _) = native.stored_position().ok_or(ReducerError::Invalid)?;
            if self.structural {
                let PartitionCommand::ProducerActivity {
                    producer_id,
                    epoch,
                    batch_base_offset,
                    batch_last_offset,
                    ..
                } = command
                else {
                    return Err(ReducerError::Invalid);
                };
                if producer_id != pid
                    || epoch != native.producer_epoch()
                    || batch_base_offset != offset
                    || batch_last_offset != self.staged.c - 1
                {
                    return Err(ReducerError::Invalid);
                }
                self.staged.broker_time = assigned_broker_time_ms;
                self.pending = None;
                self.accept();
                return Ok(());
            }
            let state = replay_batch(
                pid,
                self.state(pid, base)?,
                BatchTransition {
                    epoch: native.producer_epoch(),
                    first_sequence: native.base_sequence(),
                    records: native.records(),
                    base: offset,
                    max_timestamp: native.max_timestamp(),
                    broker_time: assigned_broker_time_ms,
                },
                command,
            )?;
            self.producers[self.producer_count] = Some(ProducerReplayEffect {
                producer_id: pid,
                after: Some(state),
            });
            self.producer_count += 1;
            self.staged.broker_time = assigned_broker_time_ms;
            self.pending = None;
        } else {
            match command {
                PartitionCommand::EpochStart {
                    leader_epoch,
                    start_offset,
                    ..
                } => {
                    if leader_epoch < self.staged.leader_epoch {
                        return Err(ReducerError::Epoch);
                    }
                    let reduction = reduce_epoch_start(
                        self.staged.last_epoch,
                        EpochPoint {
                            epoch: leader_epoch,
                            start: start_offset,
                        },
                        self.staged.l,
                        self.staged.c,
                    )?;
                    self.epochs[self.epoch_count] = Some(reduction);
                    self.epoch_count += 1;
                    self.staged.leader_epoch = leader_epoch;
                    self.staged.last_epoch = Some(reduction.point);
                }
                PartitionCommand::ProducerExpire {
                    producer_id,
                    expiration_broker_time_ms,
                    ..
                } => {
                    if expiration_broker_time_ms < self.staged.broker_time {
                        return Err(ReducerError::Invalid);
                    }
                    if self.structural {
                        self.staged.broker_time = expiration_broker_time_ms;
                        self.accept();
                        return Ok(());
                    }
                    let state = self.state(producer_id, base)?.ok_or(ReducerError::Stale)?;
                    replay_expiry(producer_id, state, command)?;
                    self.producers[self.producer_count] = Some(ProducerReplayEffect {
                        producer_id,
                        after: None,
                    });
                    self.producer_count += 1;
                    self.staged.broker_time = expiration_broker_time_ms;
                }
                PartitionCommand::ProducerActivity { .. } => return Err(ReducerError::Invalid),
            }
        }
        self.accept();
        Ok(())
    }
    /// Requires an independently framing-qualified seal for this exact group.
    /// Isolated seal decoding cannot establish source membership or commitment.
    pub fn finish(self, seal: CommitSeal) -> Result<GroupProjection> {
        if self.failed {
            return Err(ReducerError::Offline);
        }
        seal.validate().map_err(|_| ReducerError::Invalid)?;
        if self.frames == 0
            || self.pending.is_some()
            || seal.previous_c != self.committed_c
            || seal.next_c != self.staged.c
            || seal.leader_epoch != self.staged.leader_epoch
            || seal.data_frame_count as usize != self.frames
        {
            return Err(ReducerError::Invalid);
        }
        Ok(GroupProjection {
            anchor: self.staged,
            producers: self.producers,
            epochs: self.epochs,
        })
    }
}
