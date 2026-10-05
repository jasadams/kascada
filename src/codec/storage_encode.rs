//! Typed snapshot payload serialization, without allocation or I/O.
//!
//! The owner retains and charges every borrowed input and the output buffer.
//! Planning and encoding run in bounded CPU steps. A completed serialization is
//! not a validation capability: the existing ShapeValidator must finish before
//! the payload can be published. Inputs remain borrowed on every error.
use super::{
    CodecError as E, Result,
    state::{
        CheckpointReference, EpochEntry, InventoryEntry, Limits, PendingRoll, RetryRange,
        SourcePosition,
    },
};

/// Bounded capture destination. Implementations own their allocation credits;
/// cursor checks the complete captured ceiling before any cell is pushed.
pub trait CaptureSink<T> {
    fn len(&self) -> usize;
    fn capacity(&self) -> usize;
    fn push_cell(&mut self, value: T) -> Result<()>;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
impl<T> CaptureSink<T> for Vec<T> {
    fn len(&self) -> usize {
        Vec::len(self)
    }
    fn capacity(&self) -> usize {
        Vec::capacity(self)
    }
    fn push_cell(&mut self, value: T) -> Result<()> {
        if self.len() == self.capacity() {
            return Err(E::Pressure);
        }
        self.push(value);
        Ok(())
    }
}
#[derive(Clone, Copy)]
pub struct Producer<'a> {
    pub producer_id: i64,
    pub epoch: i16,
    pub next_sequence: i32,
    pub last_broker_time: i64,
    pub activity_revision: u64,
    pub retries: &'a [RetryRange],
}
#[derive(Clone, Copy)]
pub struct Checkpoint<'a> {
    pub l: i64,
    pub c: i64,
    pub source: SourcePosition,
    pub epochs: &'a [EpochEntry],
    pub producers: &'a [Producer<'a>],
    /// The exact coordinator payload, independently validated by ShapeValidator.
    pub coordinator: &'a [u8],
    pub last_broker_time: i64,
}
/// Inline owned producer cells; retry order remains oldest to newest.
#[derive(Clone, Copy)]
pub struct OwnedProducer {
    pub producer_id: i64,
    pub epoch: i16,
    pub next_sequence: i32,
    pub last_broker_time: i64,
    pub activity_revision: u64,
    pub retries: [RetryRange; 5],
    pub retry_count: usize,
}
#[derive(Clone, Copy)]
pub struct OwnedCheckpoint<'a> {
    pub l: i64,
    pub c: i64,
    pub source: SourcePosition,
    pub epochs: &'a [EpochEntry],
    pub producers: &'a [OwnedProducer],
    pub coordinator: &'a [u8],
    pub last_broker_time: i64,
}
#[derive(Clone, Copy)]
enum Producers<'a> {
    Borrowed(&'a [Producer<'a>]),
    Owned(&'a [OwnedProducer]),
}
impl<'a> Producers<'a> {
    fn len(self) -> usize {
        match self {
            Self::Borrowed(p) => p.len(),
            Self::Owned(p) => p.len(),
        }
    }
    fn get(self, index: usize) -> Producer<'a> {
        match self {
            Self::Borrowed(p) => p[index],
            Self::Owned(p) => {
                let p = &p[index];
                Producer {
                    producer_id: p.producer_id,
                    epoch: p.epoch,
                    next_sequence: p.next_sequence,
                    last_broker_time: p.last_broker_time,
                    activity_revision: p.activity_revision,
                    retries: &p.retries[..p.retry_count.min(5)],
                }
            }
        }
    }
    fn retries(self, index: usize) -> usize {
        match self {
            Self::Borrowed(p) => p[index].retries.len(),
            Self::Owned(p) => p[index].retry_count,
        }
    }
}
#[derive(Clone, Copy)]
struct CheckpointView<'a> {
    l: i64,
    c: i64,
    source: SourcePosition,
    epochs: &'a [EpochEntry],
    producers: Producers<'a>,
    coordinator: &'a [u8],
    last_broker_time: i64,
}
#[derive(Clone, Copy)]
pub struct PartitionState<'a> {
    pub generation_high_water: u64,
    pub l: i64,
    pub active_generation: u64,
    pub inventory: &'a [InventoryEntry],
    pub checkpoint: CheckpointReference,
    pub lifecycle_operation: [u8; 16],
    pub format_config_revision: u64,
    pub pending_roll: Option<PendingRoll>,
}
#[derive(Clone, Copy)]
pub enum Payload<'a> {
    Checkpoint(Checkpoint<'a>),
    OwnedCheckpoint(OwnedCheckpoint<'a>),
    PartitionState(PartitionState<'a>),
}
impl<'a> Payload<'a> {
    fn checkpoint(self) -> Option<CheckpointView<'a>> {
        match self {
            Self::Checkpoint(c) => Some(CheckpointView {
                l: c.l,
                c: c.c,
                source: c.source,
                epochs: c.epochs,
                producers: Producers::Borrowed(c.producers),
                coordinator: c.coordinator,
                last_broker_time: c.last_broker_time,
            }),
            Self::OwnedCheckpoint(c) => Some(CheckpointView {
                l: c.l,
                c: c.c,
                source: c.source,
                epochs: c.epochs,
                producers: Producers::Owned(c.producers),
                coordinator: c.coordinator,
                last_broker_time: c.last_broker_time,
            }),
            Self::PartitionState(_) => None,
        }
    }

    fn fields(self) -> usize {
        match self {
            Self::Checkpoint(_) | Self::OwnedCheckpoint(_) => 7,
            Self::PartitionState(_) => 8,
        }
    }
}
fn add(a: usize, b: usize) -> Result<usize> {
    a.checked_add(b).ok_or(E::Overflow)
}
fn array_len(count: usize, width: usize, cap: u32) -> Result<usize> {
    if count > cap as usize {
        return Err(E::Length);
    }
    add(4, count.checked_mul(width).ok_or(E::Overflow)?)
}
/// Constant-work creation; producer retry lengths are scanned only by `step`.
pub struct Planner<'a> {
    payload: Payload<'a>,
    lengths: [usize; 8],
    index: usize,
    limit: usize,
    done: bool,
}
impl<'a> Planner<'a> {
    pub fn new(payload: Payload<'a>, limits: Limits) -> Result<Self> {
        let mut lengths = [0; 8];
        match payload {
            Payload::Checkpoint(_) | Payload::OwnedCheckpoint(_) => {
                let c = payload.checkpoint().unwrap();
                lengths[..7].copy_from_slice(&[
                    8,
                    8,
                    24,
                    array_len(c.epochs.len(), 12, limits.epochs)?,
                    array_len(c.producers.len(), 36, limits.producers)?,
                    c.coordinator.len(),
                    8,
                ]);
            }
            Payload::PartitionState(s) => {
                lengths.copy_from_slice(&[
                    8,
                    8,
                    8,
                    array_len(s.inventory.len(), 48, limits.inventory)?,
                    64,
                    16,
                    8,
                    if s.pending_roll.is_some() { 48 } else { 0 },
                ]);
            }
        }
        Ok(Self {
            payload,
            lengths,
            index: 0,
            limit: limits.bytes,
            done: false,
        })
    }
    /// At most 128 producer entries, regardless of the requested quantum.
    pub fn step(&mut self, items: usize) -> Result<bool> {
        if items == 0 {
            return Err(E::Pressure);
        }
        if self.done {
            return Ok(true);
        }
        if let Some(c) = self.payload.checkpoint() {
            let end = self
                .index
                .saturating_add(items.min(128))
                .min(c.producers.len());
            while self.index < end {
                let n = c.producers.retries(self.index);
                if n > 5 {
                    return Err(E::Length);
                }
                self.lengths[4] = add(self.lengths[4], n * 32)?;
                self.index += 1;
            }
            if self.index < c.producers.len() {
                return Ok(false);
            }
        }
        let mut total = self.payload.fields() * 8;
        for n in &self.lengths[..self.payload.fields()] {
            u32::try_from(*n).map_err(|_| E::Length)?;
            total = add(total, *n)?;
        }
        if total > self.limit {
            return Err(E::Length);
        }
        self.done = true;
        Ok(true)
    }
    pub fn finish(self) -> Result<Plan<'a>> {
        if !self.done {
            return Err(E::Pressure);
        }
        let len =
            self.payload.fields() * 8 + self.lengths[..self.payload.fields()].iter().sum::<usize>();
        Ok(Plan {
            payload: self.payload,
            lengths: self.lengths,
            len,
        })
    }
}
#[derive(Clone, Copy)]
pub struct Plan<'a> {
    payload: Payload<'a>,
    lengths: [usize; 8],
    len: usize,
}
impl<'a> Plan<'a> {
    pub fn encoded_len(&self) -> usize {
        self.len
    }
    /// Creation does not touch output, including when its exact size is wrong.
    pub fn cursor<'o>(self, output: &'o mut [u8]) -> Result<Cursor<'a, 'o>> {
        if output.len() != self.len {
            return Err(E::Length);
        }
        Ok(Cursor {
            plan: self,
            output,
            position: 0,
            field: 0,
            header: true,
            item: 0,
            part: 0,
            scratch: [0; 64],
            pending: 0,
            pending_at: 0,
            coordinator_at: 0,
            cells: 0,
        })
    }
}
/// Fixed continuation permits owned CPU jobs to reborrow source/output each turn.
#[derive(Clone)]
pub(crate) struct Continuation {
    position: usize,
    field: usize,
    item: usize,
    part: usize,
    scratch: [u8; 64],
    pending: usize,
    pending_at: usize,
    coordinator_at: usize,
    started: bool,
    header: bool,
    cells: usize,
}
impl Default for Continuation {
    fn default() -> Self {
        Self {
            position: 0,
            field: 0,
            item: 0,
            part: 0,
            scratch: [0; 64],
            pending: 0,
            pending_at: 0,
            coordinator_at: 0,
            started: false,
            header: true,
            cells: 0,
        }
    }
}
impl Continuation {
    pub fn cells(&self) -> usize {
        self.cells
    }
    pub fn position(&self) -> usize {
        self.position
    }
}
impl Plan<'_> {
    pub(crate) fn step_owned_bounded(
        &self,
        output: &mut [u8],
        state: &mut Continuation,
        bytes: usize,
        cells: usize,
    ) -> Result<bool> {
        if output.len() != self.len {
            return Err(E::Length);
        }
        let mut c = Cursor {
            plan: *self,
            output,
            position: state.position,
            field: state.field,
            header: !state.started || state.header,
            item: state.item,
            part: state.part,
            scratch: state.scratch,
            pending: state.pending,
            pending_at: state.pending_at,
            coordinator_at: state.coordinator_at,
            cells: state.cells,
        };
        let result = c.step_cells(bytes, cells);
        *state = Continuation {
            position: c.position,
            field: c.field,
            header: c.header,
            item: c.item,
            part: c.part,
            scratch: c.scratch,
            pending: c.pending,
            pending_at: c.pending_at,
            coordinator_at: c.coordinator_at,
            started: true,
            cells: c.cells,
        };
        result
    }
}
/// Fixed 64-byte scalar cell scratch; no arrays are flattened or allocated.
pub struct Cursor<'a, 'o> {
    plan: Plan<'a>,
    output: &'o mut [u8],
    position: usize,
    field: usize,
    header: bool,
    item: usize,
    part: usize,
    scratch: [u8; 64],
    pending: usize,
    pending_at: usize,
    coordinator_at: usize,
    cells: usize,
}
impl Cursor<'_, '_> {
    pub fn position(&self) -> usize {
        self.position
    }
    pub fn is_done(&self) -> bool {
        self.position == self.plan.len
    }
    fn cell(&mut self, bytes: &[u8]) {
        self.scratch[..bytes.len()].copy_from_slice(bytes);
        self.pending = bytes.len();
        self.pending_at = 0;
    }
    fn next_field(&mut self) {
        self.field += 1;
        self.header = true;
        self.item = 0;
        self.part = 0;
    }
    fn prepare(&mut self) {
        if self.header {
            let mut h = [0; 8];
            h[..2].copy_from_slice(&((self.field + 1) as u16).to_le_bytes());
            h[2..4].copy_from_slice(&1u16.to_le_bytes());
            h[4..].copy_from_slice(&(self.plan.lengths[self.field] as u32).to_le_bytes());
            self.cell(&h);
            self.header = false;
            return;
        }
        match self.plan.payload {
            Payload::Checkpoint(_) | Payload::OwnedCheckpoint(_) => {
                let c = self.plan.payload.checkpoint().unwrap();
                match self.field {
                    0 => {
                        self.cell(&c.l.to_le_bytes());
                        self.next_field();
                    }
                    1 => {
                        self.cell(&c.c.to_le_bytes());
                        self.next_field();
                    }
                    2 => {
                        let mut b = [0; 24];
                        b[..8].copy_from_slice(&c.source.generation.to_le_bytes());
                        b[8..16].copy_from_slice(&c.source.group_sequence.to_le_bytes());
                        b[16..].copy_from_slice(&c.source.byte_position.to_le_bytes());
                        self.cell(&b);
                        self.next_field();
                    }
                    3 => {
                        if self.part == 0 {
                            self.cell(&(c.epochs.len() as u32).to_le_bytes());
                            self.part = 1;
                        } else {
                            let e = c.epochs[self.item];
                            let mut b = [0; 12];
                            b[..4].copy_from_slice(&e.epoch.to_le_bytes());
                            b[4..].copy_from_slice(&e.start.to_le_bytes());
                            self.cell(&b);
                            self.item += 1;
                        }
                        if self.item == c.epochs.len() {
                            self.next_field();
                        }
                    }
                    4 => {
                        if self.part == 0 {
                            self.cell(&(c.producers.len() as u32).to_le_bytes());
                            self.part = 1;
                        } else {
                            let p = c.producers.get(self.item);
                            if self.part == 1 {
                                let mut b = [0; 36];
                                b[..8].copy_from_slice(&p.producer_id.to_le_bytes());
                                b[8..10].copy_from_slice(&p.epoch.to_le_bytes());
                                b[12..16].copy_from_slice(&p.next_sequence.to_le_bytes());
                                b[16..24].copy_from_slice(&p.last_broker_time.to_le_bytes());
                                b[24..32].copy_from_slice(&p.activity_revision.to_le_bytes());
                                b[32..].copy_from_slice(&(p.retries.len() as u32).to_le_bytes());
                                self.cell(&b);
                                self.part = 2;
                            } else {
                                let r = p.retries[self.part - 2];
                                let mut b = [0; 32];
                                b[..4].copy_from_slice(&r.first_sequence.to_le_bytes());
                                b[4..8].copy_from_slice(&r.last_sequence.to_le_bytes());
                                b[8..16].copy_from_slice(&r.base.to_le_bytes());
                                b[16..24].copy_from_slice(&r.last.to_le_bytes());
                                b[24..].copy_from_slice(&r.max_timestamp.to_le_bytes());
                                self.cell(&b);
                                self.part += 1;
                            }
                            if self.part == p.retries.len() + 2 {
                                self.item += 1;
                                self.part = 1;
                            }
                        }
                        if self.item == c.producers.len() {
                            self.next_field();
                        }
                    }
                    5 => {
                        self.next_field();
                    } // Coordinator bytes are copied directly by step.
                    6 => {
                        self.cell(&c.last_broker_time.to_le_bytes());
                        self.next_field();
                    }
                    _ => unreachable!(),
                }
            }
            Payload::PartitionState(s) => match self.field {
                0 => {
                    self.cell(&s.generation_high_water.to_le_bytes());
                    self.next_field();
                }
                1 => {
                    self.cell(&s.l.to_le_bytes());
                    self.next_field();
                }
                2 => {
                    self.cell(&s.active_generation.to_le_bytes());
                    self.next_field();
                }
                3 => {
                    if self.part == 0 {
                        self.cell(&(s.inventory.len() as u32).to_le_bytes());
                        self.part = 1;
                    } else {
                        let e = s.inventory[self.item];
                        let mut b = [0; 48];
                        b[..8].copy_from_slice(&e.generation.to_le_bytes());
                        b[8..16].copy_from_slice(&e.base.to_le_bytes());
                        b[16] = e.status;
                        b[24..32].copy_from_slice(&e.terminal_c.to_le_bytes());
                        b[32..40].copy_from_slice(&e.terminal_seal_end.to_le_bytes());
                        b[40..].copy_from_slice(&e.terminal_group_sequence.to_le_bytes());
                        self.cell(&b);
                        self.item += 1;
                    }
                    if self.item == s.inventory.len() {
                        self.next_field();
                    }
                }
                4 => {
                    let c = s.checkpoint;
                    let mut b = [0; 64];
                    b[..8].copy_from_slice(&c.generation.to_le_bytes());
                    b[8..16].copy_from_slice(&c.c.to_le_bytes());
                    b[16..24].copy_from_slice(&c.group_sequence.to_le_bytes());
                    b[24..32].copy_from_slice(&c.byte_position.to_le_bytes());
                    b[32..].copy_from_slice(&c.sha256);
                    self.cell(&b);
                    self.next_field();
                }
                5 => {
                    self.cell(&s.lifecycle_operation);
                    self.next_field();
                }
                6 => {
                    self.cell(&s.format_config_revision.to_le_bytes());
                    self.next_field();
                }
                7 => {
                    if let Some(r) = s.pending_roll {
                        let mut b = [0; 48];
                        b[..16].copy_from_slice(&r.operation);
                        b[16..24].copy_from_slice(&r.old_generation.to_le_bytes());
                        b[24..32].copy_from_slice(&r.new_generation.to_le_bytes());
                        b[32..40].copy_from_slice(&r.successor_base.to_le_bytes());
                        b[40..].copy_from_slice(&r.predecessor_c.to_le_bytes());
                        self.cell(&b);
                    }
                    self.next_field();
                }
                _ => unreachable!(),
            },
        }
    }
    /// Writes at most 64 KiB, even when a larger quantum is requested.
    pub fn step(&mut self, bytes: usize) -> Result<bool> {
        self.step_cells(bytes, 128)
    }
    pub fn step_cells(&mut self, bytes: usize, max_cells: usize) -> Result<bool> {
        if bytes == 0 || max_cells == 0 {
            return Err(E::Pressure);
        }
        let mut left = bytes.min(65_536);
        let mut cells = 0;
        while left > 0 && !self.is_done() {
            if self.pending_at < self.pending {
                let n = (self.pending - self.pending_at).min(left);
                self.output[self.position..self.position + n]
                    .copy_from_slice(&self.scratch[self.pending_at..self.pending_at + n]);
                self.position += n;
                self.pending_at += n;
                left -= n;
                continue;
            }
            if self.field == 5
                && !self.header
                && let Some(c) = self.plan.payload.checkpoint()
            {
                let n = (c.coordinator.len() - self.coordinator_at).min(left);
                self.output[self.position..self.position + n]
                    .copy_from_slice(&c.coordinator[self.coordinator_at..self.coordinator_at + n]);
                self.position += n;
                self.coordinator_at += n;
                left -= n;
                if self.coordinator_at == c.coordinator.len() {
                    self.next_field();
                }
                continue;
            }
            if cells == max_cells.min(128) {
                break;
            }
            self.prepare();
            cells += 1;
            self.cells += 1;
        }
        Ok(self.is_done())
    }
}

impl<'a> Plan<'a> {
    /// Captured retry count was accumulated in bounded source enumeration. The
    /// CPU shape validator independently checks every encoded producer/range.
    pub(crate) fn owned_checkpoint(
        c: OwnedCheckpoint<'a>,
        limits: Limits,
        retries: usize,
    ) -> Result<Self> {
        let lengths = [
            8,
            8,
            24,
            array_len(c.epochs.len(), 12, limits.epochs)?,
            add(
                array_len(c.producers.len(), 36, limits.producers)?,
                retries.checked_mul(32).ok_or(E::Overflow)?,
            )?,
            c.coordinator.len(),
            8,
            0,
        ];
        let mut len = 56usize;
        for n in &lengths[..7] {
            len = add(len, *n)?;
        }
        if len > limits.bytes || lengths[..7].iter().any(|n| *n > u32::MAX as usize) {
            return Err(E::Length);
        }
        Ok(Self {
            payload: Payload::OwnedCheckpoint(c),
            lengths,
            len,
        })
    }
}
