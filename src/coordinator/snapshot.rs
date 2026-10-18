//! Complete frozen snapshot capture. The caller pins the immutable committed root;
//! every step has bounded comparisons, metadata work and byte copying.
use super::*;
use crate::{
    buffer::OwnedBuffer,
    codec::{FieldWriter, Writer},
};

pub(crate) struct Capture {
    state: CommittedState,
    order: [u8; GROUPS],
    groups: usize,
    sorted: usize,
    insert: usize,
    current: u8,
    phase: u8,
    kind: u16,
    group: usize,
    row: usize,
    size: usize,
    output: Option<OwnedBuffer>,
    initialization: Option<crate::buffer::BufferInitialization>,
    position: usize,
    copied: usize,
    entry: bool,
    offset: i64,
    _credit: Lease,
}
impl Owner {
    pub(crate) fn snapshot_capture(&self, offset: i64) -> Result<Capture> {
        if self.offline || !std::ptr::eq(self.pending.get(), self.committed.get()) || offset < -1 {
            return Err(CodecError::Semantics);
        }
        Capture::prepare(&self.ctx, self.committed()?, offset)
    }
}
impl Capture {
    pub(crate) fn prepare(ctx: &ShardContext, state: CommittedState, offset: i64) -> Result<Self> {
        if offset < -1 {
            return Err(CodecError::Semantics);
        }
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(size_of::<Capture>() as u64, 1))
            .map_err(|_| CodecError::Pressure)?;
        let groups = state
            .root
            .get()
            .rows()
            .partition_point(|r| matches!(r, Row::Group(_)));
        Ok(Capture {
            state,
            order: std::array::from_fn(|i| i as u8),
            groups,
            sorted: 1,
            insert: 1,
            current: 1,
            phase: 0,
            kind: 1,
            group: 0,
            row: 0,
            size: 16,
            output: None,
            initialization: None,
            position: 16,
            copied: 0,
            entry: false,
            offset,
            _credit: credit,
        })
    }
}
pub(crate) struct RebaseBasis {
    before: LeasedArc<Root>,
    order: [u8; GROUPS],
    inverse: [u8; GROUPS],
    bytes: (usize, usize),
}
pub(crate) struct Rebased {
    before: LeasedArc<Root>,
    pending: LeasedArc<Root>,
    committed: LeasedArc<Root>,
    staging_bytes: u64,
}
impl Rebased {
    pub(crate) fn staging_bytes(&self) -> u64 {
        self.staging_bytes
    }
}
fn arc_bytes<T>() -> Result<u64> {
    LeasedArc::<T>::allocation_charge()
        .map(|c| c.bytes)
        .map_err(|_| CodecError::Overflow)
}
impl Capture {
    fn rebase_basis(&self) -> Result<RebaseBasis> {
        let mut inverse = [0; GROUPS];
        for index in 0..self.groups {
            inverse[self.order[index] as usize] = index as u8;
        }
        Ok(RebaseBasis {
            inverse,
            bytes: {
                let bytes = self
                    .output
                    .as_ref()
                    .ok_or(CodecError::Semantics)?
                    .as_slice();
                (bytes.as_ptr() as usize, bytes.len())
            },
            before: self
                .state
                .root
                .try_clone()
                .map_err(|_| CodecError::Pressure)?,
            order: self.order,
        })
    }
}
impl Capture {
    fn id(&self, slot: usize) -> &[u8] {
        let Row::Group(g) = &self.state.root.get().rows()[slot] else {
            unreachable!()
        };
        g.identity.get().id.bytes()
    }
    fn advance(&mut self) {
        match self.kind {
            1 | 2 => {
                self.group += 1;
                if self.group == self.groups {
                    self.group = 0;
                    self.kind += 1;
                    self.row = self.groups;
                }
            }
            3 => self.row += 1,
            4 | 5 => self.row += 1,
            _ => (),
        }
        self.entry = false;
        self.copied = 0;
    }
    fn select(&mut self) -> Option<(usize, u16)> {
        let rows = self.state.root.get().rows();
        loop {
            match self.kind {
                1 | 2 if self.groups == 0 => {
                    self.kind = 3;
                    self.row = 0;
                }
                1 | 2 => return Some((self.order[self.group] as usize, self.kind)),
                3 => {
                    if self.group == self.groups {
                        self.kind = 4;
                        self.row =
                            rows.partition_point(|r| matches!(r, Row::Group(_) | Row::Offset(_)));
                        continue;
                    }
                    let slot = self.order[self.group];
                    if self.row == self.groups {
                        self.row = self.groups
                            + rows[self.groups..].partition_point(|r| match r {
                                Row::Offset(o) => o.identity.get().key.group < slot,
                                _ => false,
                            });
                    }
                    if let Some(Row::Offset(o)) = rows.get(self.row)
                        && o.identity.get().key.group == slot
                    {
                        return Some((self.row, 3));
                    }
                    self.group += 1;
                    self.row = self.groups;
                }
                4 if matches!(rows.get(self.row), Some(Row::Fence(_))) => {
                    return Some((self.row, 4));
                }
                4 => self.kind = 5,
                5 if self.row < rows.len() => return Some((self.row, 5)),
                _ => return None,
            }
        }
    }
    /// One group comparison (<=65534 bytes), one row size, or <=65536 copied
    /// value bytes per call. Long raw values never copy in their header turn.
    pub(crate) fn step(&mut self, ctx: &ShardContext) -> Result<bool> {
        ctx.validate(&ctx.token())
            .map_err(|_| CodecError::Identity)?;
        if self.phase == 0 {
            if self.sorted < self.groups {
                let a = self.id(self.current as usize);
                let b = self.id(self.order[self.insert - 1] as usize);
                let order = (a.len() as u32)
                    .to_le_bytes()
                    .cmp(&(b.len() as u32).to_le_bytes())
                    .then_with(|| a.cmp(b));
                if order.is_lt() {
                    self.order[self.insert] = self.order[self.insert - 1];
                    self.insert -= 1;
                }
                if !order.is_lt() || self.insert == 0 {
                    self.order[self.insert] = self.current;
                    self.sorted += 1;
                    self.insert = self.sorted;
                    self.current = self.sorted as u8;
                }
                return Ok(false);
            }
            self.phase = 1;
        }
        if self.phase == 1 {
            if let Some((row, kind)) = self.select() {
                let mut scalar = [0; 512];
                let (_, group, _suffix, raw) = parts(&self.state, row, kind, &mut scalar)?;
                let key = 4 + if kind == 4 {
                    16
                } else {
                    4 + group.len() + if kind == 3 { 20 } else { 0 }
                };
                self.size = self
                    .size
                    .checked_add(8 + key + 4 + raw.len())
                    .ok_or(CodecError::Overflow)?;
                if self.size > ctx.config().raw().limits.snapshot_staging_bytes as usize {
                    return Err(CodecError::Pressure);
                }
                self.advance();
                return Ok(false);
            }
            if self.initialization.is_none() {
                self.initialization = Some(
                    crate::buffer::BufferInitialization::prepare(
                        ctx.memory().pool(Pool::Checkpoint),
                        self.size,
                    )
                    .map_err(|_| CodecError::Pressure)?,
                );
                return Ok(false);
            }
            if !self.initialization.as_mut().unwrap().step(65536) {
                return Ok(false);
            }
            self.output = Some(
                self.initialization
                    .take()
                    .unwrap()
                    .finish()
                    .map_err(|_| CodecError::Semantics)?,
            );
            let mut w = Writer::new(&mut self.output.as_mut().unwrap().as_mut_slice()[..16]);
            w.u16(1)?;
            w.u16(0)?;
            w.i64(self.offset)?;
            let count = self.state.root.get().rows().len() + self.groups;
            w.u32(count.try_into().map_err(|_| CodecError::Length)?)?;
            self.kind = 1;
            self.group = 0;
            self.row = 0;
            self.phase = 2;
            return Ok(false);
        }
        if self.phase == 2 {
            let Some((row, kind)) = self.select() else {
                if self.position != self.size {
                    return Err(CodecError::Length);
                }
                self.phase = 3;
                return Ok(true);
            };
            let mut scalar = [0; 512];
            let (topic, group, suffix, raw) = parts(&self.state, row, kind, &mut scalar)?;
            let output = self.output.as_mut().unwrap().as_mut_slice();
            if !self.entry {
                let mut w = Writer::new(&mut output[self.position..]);
                let key = 4 + if kind == 4 {
                    16
                } else {
                    4 + group.len() + if kind == 3 { 20 } else { 0 }
                };
                w.u32(key as u32)?;
                w.u16(1)?;
                w.u16(kind)?;
                if kind == 4 {
                    w.put(&topic)?;
                } else {
                    w.u32(group.len() as u32)?;
                    w.put(group)?;
                    if kind == 3 {
                        w.put(&suffix)?;
                    }
                }
                w.u32((raw.len() + 4) as u32)?;
                w.u16(1)?;
                w.u16(0)?;
                self.position += w.position();
                self.entry = true;
                return Ok(false);
            }
            let end = (self.copied + 65536).min(raw.len());
            output[self.position..self.position + end - self.copied]
                .copy_from_slice(&raw[self.copied..end]);
            self.position += end - self.copied;
            self.copied = end;
            if end == raw.len() {
                self.advance();
            }
            return Ok(false);
        }
        Ok(true)
    }
    pub(crate) fn finish_with_basis(self) -> Result<(OwnedBuffer, RebaseBasis)> {
        let basis = self.rebase_basis()?;
        Ok((self.finish()?, basis))
    }
    pub(crate) fn finish(mut self) -> Result<OwnedBuffer> {
        if self.phase != 3 {
            return Err(CodecError::Semantics);
        }
        self.output.take().ok_or(CodecError::Semantics)
    }
}
// All scalar records fit this fixed local operand; raw retained records are
// borrowed, never decoded/copied as an unbounded shard operation.
type SnapshotParts<'a> = ([u8; 16], &'a [u8], [u8; 20], &'a [u8]);
fn parts<'a>(
    state: &'a CommittedState,
    index: usize,
    kind: u16,
    scalar: &'a mut [u8; 512],
) -> Result<SnapshotParts<'a>> {
    let row = &state.root.get().rows()[index];
    let mut suffix = [0; 20];
    match row {
        Row::Transaction(t) => Ok((
            [0; 16],
            t.identity.get().id.bytes(),
            suffix,
            t.value.bytes(),
        )),
        Row::Group(g) => {
            let id = g.identity.get().id.bytes();
            let mut w = FieldWriter::new(scalar);
            if kind == 1 {
                let v = g.generation;
                w.field(1, true, &v.issued.to_le_bytes())?;
                w.field(2, true, &v.completed.to_le_bytes())?;
                w.field(3, true, &[v.status])?;
                w.field(4, true, &v.timeout_ms.to_le_bytes())?;
                w.field(5, true, &v.operation)?;
                w.field(6, true, &v.broker_time.to_le_bytes())?;
            } else {
                match &g.state {
                    State::Record(r) => return Ok(([0; 16], id, suffix, r.bytes())),
                    State::Initial {
                        managed,
                        operation,
                        time,
                    } => {
                        w.field(1, true, &(-1i32).to_le_bytes())?;
                        w.field(2, true, &[1])?;
                        w.field(3, true, &[u8::from(*managed)])?;
                        for field in 4..=6 {
                            w.field(field, true, &[0])?;
                        }
                        w.field(7, true, &0u32.to_le_bytes())?;
                        let mut empty = [0; 9];
                        empty[0] = 1;
                        empty[1..].copy_from_slice(&time.to_le_bytes());
                        w.field(8, true, &empty)?;
                        w.field(9, true, &1u64.to_le_bytes())?;
                        w.field(10, true, operation)?;
                        w.field(11, true, &time.to_le_bytes())?;
                    }
                }
            }
            let n = w.finish()?;
            Ok(([0; 16], id, suffix, &scalar[..n]))
        }
        Row::Offset(o) => {
            let key = o.identity.get().key;
            let Row::Group(g) = &state.root.get().rows()[key.group as usize] else {
                return Err(CodecError::Identity);
            };
            suffix[..16].copy_from_slice(&key.topic);
            suffix[16..].copy_from_slice(&key.partition.to_le_bytes());
            Ok((
                [0; 16],
                g.identity.get().id.bytes(),
                suffix,
                o.value.bytes(),
            ))
        }
        Row::Fence(f) => {
            let v = f.fence;
            let c = f
                .receipt
                .get()
                .position
                .get()
                .ok_or(CodecError::Semantics)?;
            let mut w = FieldWriter::new(scalar);
            w.field(1, true, &v.operation)?;
            w.field(2, true, &v.delete_revision.to_le_bytes())?;
            w.field(3, true, &v.version.to_le_bytes())?;
            w.field(4, true, &v.broker_time.to_le_bytes())?;
            w.field(5, true, &[u8::from(v.cleanup_complete)])?;
            w.field(6, true, &c.source_generation.to_le_bytes())?;
            w.field(7, true, &c.group_sequence.to_le_bytes())?;
            w.field(8, true, &c.seal_end.to_le_bytes())?;
            w.field(9, true, &c.command_offset.to_le_bytes())?;
            w.field(10, true, &c.seal_c.to_le_bytes())?;
            let n = w.finish()?;
            Ok((f.topic, &[], suffix, &scalar[..n]))
        }
    }
}

/// Only used after complete checkpoint CPU shape/identity qualification. The
/// incomplete builder is private and retires with the ordinary funded custody.
pub(crate) struct Restore {
    source: LeasedArc<Source>,
    range: Range<usize>,
    position: usize,
    left: u32,
    version: u64,
    builder: Option<RootBuilder>,
    groups: usize,
    states: usize,
    offset_group: usize,
    role: (u32, u32),
    rebase: Option<RebaseBasis>,
    ordered: Option<RootBuilder>,
    reordered: usize,
    staging_bytes: u64,
    staging_limit: u64,
    _credit: Lease,
}
impl Owner {
    pub(crate) fn snapshot_restore(
        &self,
        input: SharedBuffer,
        range: Range<usize>,
        role: (u32, u32),
    ) -> Result<Restore> {
        self.snapshot_restore_inner(
            input,
            range,
            role,
            None,
            self.ctx.config().raw().limits.snapshot_staging_bytes,
        )
    }
    pub(crate) fn snapshot_rebase(
        &self,
        input: SharedBuffer,
        range: Range<usize>,
        role: (u32, u32),
        basis: RebaseBasis,
        staging_limit: u64,
    ) -> Result<Restore> {
        if input
            .as_slice()
            .get(range.clone())
            .is_none_or(|bytes| (bytes.as_ptr() as usize, bytes.len()) != basis.bytes)
            || !std::ptr::eq(basis.before.get(), self.committed.get())
            || !std::ptr::eq(self.pending.get(), self.committed.get())
            || self.offline
        {
            return Err(CodecError::Semantics);
        }
        self.snapshot_restore_inner(input, range, role, Some(basis), staging_limit)
    }
    fn snapshot_restore_inner(
        &self,
        input: SharedBuffer,
        range: Range<usize>,
        role: (u32, u32),
        rebase: Option<RebaseBasis>,
        staging_limit: u64,
    ) -> Result<Restore> {
        let bytes = input
            .as_slice()
            .get(range.clone())
            .ok_or(CodecError::Length)?;
        let limits = Limits {
            bytes: bytes.len(),
            ..Limits::default()
        };
        let snapshot = crate::codec::coordinator::SnapshotRef::new(bytes, limits)?;
        if rebase.is_none()
            && (self.committed.get().version != 0 || self.pending.get().version != 0)
        {
            return Err(CodecError::Semantics);
        }
        let count = snapshot.entry_count;
        let version =
            u64::try_from(snapshot.command_offset + 1).map_err(|_| CodecError::Overflow)?;
        if rebase
            .as_ref()
            .is_some_and(|basis| basis.before.get().version != version)
        {
            return Err(CodecError::Semantics);
        }
        // Prospective retained layout is checked BEFORE Source or either row
        // backing exists, against the exact remaining whole-checkpoint budget.
        let staging_bytes = if let Some(basis) = rebase.as_ref() {
            let rows = (count.max(1) as usize)
                .checked_mul(size_of::<Row>())
                .and_then(|n| n.checked_add(size_of::<(Vec<Row>, Lease)>()))
                .ok_or(CodecError::Overflow)? as u64;
            size_of::<Restore>() as u64
                + 2 * rows
                + basis
                    .before
                    .get()
                    .backing
                    .as_ref()
                    .unwrap()
                    ._credit
                    .charge()
                    .bytes
                + arc_bytes::<Source>()?
                + 2 * arc_bytes::<Root>()?
                + 4 * LeasedArc::<Root>::reference_charge().bytes
                + LeasedArc::<Source>::reference_charge().bytes
                + SharedBuffer::reference_charge().bytes
        } else {
            0
        };
        if staging_bytes > staging_limit {
            return Err(CodecError::Pressure);
        }
        let credit = self
            .ctx
            .memory()
            .pool(Pool::Coordinator)
            .try_reserve(Capacity::new(size_of::<Restore>() as u64, 1))
            .map_err(|_| CodecError::Pressure)?;
        let backing = self
            .ctx
            .memory()
            .pool(Pool::Coordinator)
            .try_reserve(Capacity::new(input.capacity() as u64, 1))
            .map_err(|_| CodecError::Pressure)?;
        let source = LeasedArc::try_new(
            self.ctx.memory().pool(Pool::Coordinator),
            Source {
                input,
                _bytes: backing,
            },
        )
        .map_err(|_| CodecError::Pressure)?;
        let builder = Self::builder(&self.ctx, &self.custody, count.max(1) as usize)?;
        let ordered = rebase
            .as_ref()
            .map(|_| Self::builder(&self.ctx, &self.custody, count.max(1) as usize))
            .transpose()?;
        Ok(Restore {
            staging_bytes,
            staging_limit,
            source,
            range,
            position: 16,
            left: count,
            version,
            builder: Some(builder),
            groups: 0,
            states: 0,
            offset_group: 0,
            role,
            rebase,
            ordered,
            reordered: 0,
            _credit: credit,
        })
    }
    pub(crate) fn matches_rebased(&self, rebased: &Rebased, c: i64) -> bool {
        !self.offline
            && std::ptr::eq(self.pending.get(), rebased.before.get())
            && std::ptr::eq(self.committed.get(), rebased.before.get())
            && i64::try_from(rebased.committed.get().version).ok() == Some(c)
            && rebased.committed.get().version == self.committed.get().version
    }
    #[allow(clippy::result_large_err)]
    pub(crate) fn install_rebased(
        &mut self,
        rebased: Rebased,
        c: i64,
    ) -> std::result::Result<(), (Rebased, CodecError)> {
        if !self.matches_rebased(&rebased, c) {
            return Err((rebased, CodecError::Semantics));
        }
        self.pending = rebased.pending;
        self.committed = rebased.committed;
        Ok(())
    }
    pub(crate) fn finish_snapshot_restore(&mut self, mut restore: Restore) -> Result<()> {
        if restore.left != 0
            || restore.position != restore.range.len()
            || restore.groups != restore.states
        {
            return Err(CodecError::Semantics);
        }
        let root = restore.builder.take().unwrap().finish(
            restore.version,
            Work::default(),
            self.ctx.memory().pool(Pool::Coordinator),
        )?;
        let committed = root.try_clone().map_err(|_| CodecError::Pressure)?;
        self.pending = root;
        self.committed = committed;
        Ok(())
    }
}
impl Restore {
    pub(crate) fn finish_rebase(mut self, ctx: &ShardContext) -> Result<Rebased> {
        if self.left != 0 || self.position != self.range.len() || self.groups != self.states {
            return Err(CodecError::Semantics);
        }
        let basis = self.rebase.take().ok_or(CodecError::Semantics)?;
        if self.reordered != basis.before.get().rows().len() {
            return Err(CodecError::Semantics);
        }
        let root = self.ordered.take().ok_or(CodecError::Semantics)?.finish(
            self.version,
            Work::default(),
            ctx.memory().pool(Pool::Coordinator),
        )?;
        let committed = root.try_clone().map_err(|_| CodecError::Pressure)?;
        Ok(Rebased {
            before: basis.before,
            pending: root,
            committed,
            staging_bytes: self.staging_bytes,
        })
    }
    fn admit_staging(&mut self, _ctx: &ShardContext, bytes: u64) -> Result<()> {
        if self.rebase.is_some() {
            let next = self
                .staging_bytes
                .checked_add(bytes)
                .ok_or(CodecError::Overflow)?;
            if next > self.staging_limit {
                return Err(CodecError::Pressure);
            }
            self.staging_bytes = next;
        }
        Ok(())
    }
    fn old_group(&self, canonical: usize) -> Result<Option<&GroupRow>> {
        let Some(basis) = self.rebase.as_ref() else {
            return Ok(None);
        };
        match basis
            .before
            .get()
            .rows()
            .get(basis.order[canonical] as usize)
        {
            Some(Row::Group(group)) => Ok(Some(group)),
            _ => Err(CodecError::Identity),
        }
    }
    /// Preserve original live slots and their offset ordering. One source row
    /// lookup/copy per turn; no whole-array sort or scalar slot rewrite.
    fn reorder_step(&mut self, ctx: &ShardContext) -> Result<bool> {
        let Some(basis) = self.rebase.as_ref() else {
            return Ok(true);
        };
        let original = basis.before.get().rows();
        if self.reordered == original.len() {
            return Ok(true);
        }
        let cost = match &original[self.reordered] {
            Row::Group(group) => {
                LeasedArc::<GroupIdentity>::reference_charge().bytes
                    + LeasedArc::<Source>::reference_charge().bytes
                    + if group.members.is_some() {
                        LeasedArc::<Lease>::reference_charge().bytes
                    } else {
                        0
                    }
            }
            Row::Offset(_) => {
                arc_bytes::<OffsetIdentity>()?
                    + LeasedArc::<Lease>::reference_charge().bytes
                    + LeasedArc::<Source>::reference_charge().bytes
            }
            Row::Fence(_) => LeasedArc::<Receipt>::reference_charge().bytes,
            Row::Transaction(_) => {
                LeasedArc::<TransactionIdentity>::reference_charge().bytes
                    + LeasedArc::<Source>::reference_charge().bytes
                    + LeasedArc::<Enrollment>::reference_charge().bytes
            }
        };
        self.admit_staging(ctx, cost)?;
        let basis = self.rebase.as_ref().unwrap();
        let original = basis.before.get().rows();
        let candidate = &self
            .builder
            .as_ref()
            .unwrap()
            .backing
            .as_ref()
            .unwrap()
            .rows;
        let first = self.groups;
        let last = first + candidate[first..].partition_point(|r| matches!(r, Row::Offset(_)));
        let row = match &original[self.reordered] {
            Row::Group(_) => candidate[basis.inverse[self.reordered] as usize].clone_pin()?,
            Row::Offset(old) => {
                let key = old.identity.get().key;
                let canonical = OffsetKey {
                    group: basis.inverse[key.group as usize],
                    ..key
                };
                let index = candidate[first..last]
                    .binary_search_by_key(&canonical, |r| match r {
                        Row::Offset(o) => o.identity.get().key,
                        _ => unreachable!(),
                    })
                    .map_err(|_| CodecError::Identity)?;
                let Row::Offset(value) = &candidate[first + index] else {
                    unreachable!()
                };
                let count = value
                    .identity
                    .get()
                    ._count
                    .try_clone()
                    .map_err(|_| CodecError::Pressure)?;
                let identity = LeasedArc::try_new(
                    ctx.memory().pool(Pool::Coordinator),
                    OffsetIdentity { key, _count: count },
                )
                .map_err(|_| CodecError::Pressure)?;
                Row::Offset(OffsetRow {
                    identity,
                    value: value.value.clone_pin()?,
                })
            }
            Row::Fence(old) => {
                let end = last + candidate[last..].partition_point(|r| matches!(r, Row::Fence(_)));
                let index = candidate[last..end]
                    .binary_search_by_key(&old.topic, |r| match r {
                        Row::Fence(f) => f.topic,
                        _ => unreachable!(),
                    })
                    .map_err(|_| CodecError::Identity)?;
                candidate[last + index].clone_pin()?
            }
            Row::Transaction(old) => {
                let start = candidate.partition_point(|r| !matches!(r, Row::Transaction(_)));
                let original_start =
                    original.partition_point(|r| !matches!(r, Row::Transaction(_)));
                let row = candidate
                    .get(start + self.reordered - original_start)
                    .ok_or(CodecError::Identity)?;
                let Row::Transaction(new) = row else {
                    return Err(CodecError::Identity);
                };
                if old.identity.get().id.bytes() != new.identity.get().id.bytes() {
                    return Err(CodecError::Identity);
                }
                row.clone_pin()?
            }
        };
        self.ordered.as_mut().unwrap().push(row)?;
        self.reordered += 1;
        Ok(false)
    }
    fn slice(&self, bytes: &[u8]) -> Result<Slice> {
        let base = self.source.get().input.as_slice().as_ptr() as usize;
        let start = (bytes.as_ptr() as usize)
            .checked_sub(base)
            .ok_or(CodecError::Identity)?;
        if start + bytes.len() > self.source.get().input.capacity() {
            return Err(CodecError::Identity);
        }
        Ok(Slice {
            source: self.source.try_clone().map_err(|_| CodecError::Pressure)?,
            range: start..start + bytes.len(),
        })
    }
    pub(crate) fn step(&mut self, ctx: &ShardContext) -> Result<bool> {
        ctx.validate(&ctx.token())
            .map_err(|_| CodecError::Identity)?;
        if self.left == 0 {
            return self.reorder_step(ctx);
        }
        let source = self.source.try_clone().map_err(|_| CodecError::Pressure)?;
        let bytes = &source.get().input.as_slice()[self.range.clone()];
        let limits = Limits {
            bytes: bytes.len(),
            ..Limits::default()
        };
        let mut r = crate::codec::Reader::new(&bytes[self.position..]);
        let n = r.u32()? as usize;
        let key = KeyRef::decode(r.take(n)?, limits)?;
        let n = r.u32()? as usize;
        let value = RecordRef::nested(key.record_kind(), r.take(n)?)?;
        let consumed = r.position();
        let representation = match key {
            KeyRef::GroupGeneration(_) => {
                arc_bytes::<GroupIdentity>()?
                    + LeasedArc::<Lease>::reference_charge().bytes
                    + LeasedArc::<Source>::reference_charge().bytes
            }
            KeyRef::GroupState(_) => {
                LeasedArc::<Source>::reference_charge().bytes
                    + if GroupState::Record(value).members(limits)? > 0 {
                        arc_bytes::<Lease>()?
                    } else {
                        0
                    }
            }
            KeyRef::Offset { group, .. } => {
                let matches = self
                    .builder
                    .as_ref()
                    .unwrap()
                    .backing
                    .as_ref()
                    .unwrap()
                    .rows
                    .get(self.offset_group)
                    .is_some_and(|row| match row {
                        Row::Group(g) => g.identity.get().id.bytes() == group,
                        _ => false,
                    });
                if matches {
                    arc_bytes::<OffsetIdentity>()?
                        + LeasedArc::<Lease>::reference_charge().bytes
                        + LeasedArc::<Source>::reference_charge().bytes
                } else {
                    0
                }
            }
            KeyRef::TopicFence(_) => arc_bytes::<Receipt>()?,
            KeyRef::TransactionState(_) => {
                arc_bytes::<TransactionIdentity>()?
                    + 2 * LeasedArc::<Source>::reference_charge().bytes
                    + arc_bytes::<Enrollment>()?
            }
        };
        self.admit_staging(ctx, representation)?;
        let row = match key {
            KeyRef::TransactionState(id) => {
                if self.states != self.groups {
                    return Err(CodecError::Semantics);
                }
                use sha2::{Digest, Sha256};
                let hash = Sha256::digest(id);
                if self.role.1 == 0
                    || u64::from_be_bytes(hash[..8].try_into().unwrap()) % u64::from(self.role.1)
                        != u64::from(self.role.0)
                {
                    return Err(CodecError::Identity);
                }
                let count = if let Some(basis) = self.rebase.as_ref() {
                    let original = basis.before.get().rows();
                    let start = original.partition_point(|r| !matches!(r, Row::Transaction(_)));
                    let index = self.builder.as_ref().unwrap().transactions;
                    let Some(Row::Transaction(old)) = original.get(start + index) else {
                        return Err(CodecError::Identity);
                    };
                    if old.identity.get().id.bytes() != id {
                        return Err(CodecError::Identity);
                    }
                    old.identity
                        .get()
                        ._count
                        .try_clone()
                        .map_err(|_| CodecError::Pressure)?
                } else {
                    let count = ctx
                        .counts()
                        .budget(Count::Transactions)
                        .try_reserve(Capacity::new(0, 1))
                        .map_err(|_| CodecError::Pressure)?;
                    LeasedArc::try_new(ctx.memory().pool(Pool::Coordinator), count)
                        .map_err(|_| CodecError::Pressure)?
                };
                let identity = LeasedArc::try_new(
                    ctx.memory().pool(Pool::Coordinator),
                    TransactionIdentity {
                        id: self.slice(id)?,
                        _count: count,
                    },
                )
                .map_err(|_| CodecError::Pressure)?;
                let count = reducer::Transaction::record(value).partitions()?.count;
                let enrollment = if count == 0 {
                    None
                } else if let Some(basis) = self.rebase.as_ref() {
                    let original = basis.before.get().rows();
                    let start = original.partition_point(|r| !matches!(r, Row::Transaction(_)));
                    let index = self.builder.as_ref().unwrap().transactions;
                    let Some(Row::Transaction(old)) = original.get(start + index) else {
                        return Err(CodecError::Identity);
                    };
                    old.enrollment
                        .as_ref()
                        .map(|e| e.try_clone().map_err(|_| CodecError::Pressure))
                        .transpose()?
                } else {
                    let count = ctx
                        .counts()
                        .budget(Count::TransactionMembers)
                        .try_reserve(Capacity::new(0, u64::from(count)))
                        .map_err(|_| CodecError::Pressure)?;
                    let field = value
                        .fields()
                        .find(|f| f.as_ref().is_ok_and(|f| f.id == 12))
                        .ok_or(CodecError::MissingField)??;
                    Some(
                        LeasedArc::try_new(
                            ctx.memory().pool(Pool::Coordinator),
                            Enrollment {
                                keys: self.slice(field.bytes)?,
                                _count: count,
                            },
                        )
                        .map_err(|_| CodecError::Pressure)?,
                    )
                };
                Some(Row::Transaction(TransactionRow {
                    identity,
                    value: self.slice(value.field_bytes())?,
                    enrollment,
                }))
            }
            KeyRef::GroupGeneration(id) => {
                if self.groups == GROUPS || self.states != 0 {
                    return Err(CodecError::Semantics);
                }
                use sha2::{Digest, Sha256};
                let hash = Sha256::digest(id);
                if self.role.1 == 0
                    || u64::from_be_bytes(hash[..8].try_into().unwrap()) % u64::from(self.role.1)
                        != u64::from(self.role.0)
                {
                    return Err(CodecError::Identity);
                }
                let count = if let Some(old) = self.old_group(self.groups)? {
                    if old.identity.get().id.bytes() != id {
                        return Err(CodecError::Identity);
                    }
                    old.identity
                        .get()
                        ._count
                        .try_clone()
                        .map_err(|_| CodecError::Pressure)?
                } else {
                    let count = ctx
                        .counts()
                        .budget(Count::Groups)
                        .try_reserve(Capacity::new(0, 1))
                        .map_err(|_| CodecError::Pressure)?;
                    LeasedArc::try_new(ctx.memory().pool(Pool::Coordinator), count)
                        .map_err(|_| CodecError::Pressure)?
                };
                let identity = LeasedArc::try_new(
                    ctx.memory().pool(Pool::Coordinator),
                    GroupIdentity {
                        id: self.slice(id)?,
                        _count: count,
                    },
                )
                .map_err(|_| CodecError::Pressure)?;
                let generation = Generation {
                    issued: i32v(value, 1, limits)?,
                    completed: i32v(value, 2, limits)?,
                    status: u8v(value, 3, limits)?,
                    timeout_ms: i32v(value, 4, limits)?,
                    operation: uuidv(value, 5, limits)?,
                    broker_time: i64v(value, 6, limits)?,
                };
                self.groups += 1;
                Some(Row::Group(GroupRow {
                    identity,
                    generation,
                    state: State::Initial {
                        managed: false,
                        operation: generation.operation,
                        time: generation.broker_time,
                    },
                    members: None,
                }))
            }
            KeyRef::GroupState(id) => {
                if self.states >= self.groups {
                    return Err(CodecError::Semantics);
                }
                let Row::Group(group) = &self
                    .builder
                    .as_ref()
                    .unwrap()
                    .backing
                    .as_ref()
                    .unwrap()
                    .rows[self.states]
                else {
                    return Err(CodecError::Semantics);
                };
                if group.identity.get().id.bytes() != id {
                    return Err(CodecError::Identity);
                }
                let value = self.slice(value.field_bytes())?;
                let count = GroupState::Record(value.record(RecordKind::GroupState))
                    .members(limits)? as u64;
                // A different raw State::Record backing is a distinct retained
                // member representation even when all decoded values are equal.
                let members = if count > 0 {
                    let credit = ctx
                        .counts()
                        .budget(Count::Members)
                        .try_reserve(Capacity::new(0, count))
                        .map_err(|_| CodecError::Pressure)?;
                    Some(
                        LeasedArc::try_new(ctx.memory().pool(Pool::Coordinator), credit)
                            .map_err(|_| CodecError::Pressure)?,
                    )
                } else {
                    None
                };
                let b = self.builder.as_mut().unwrap();
                b.members = b
                    .members
                    .checked_add(count as usize)
                    .ok_or(CodecError::Overflow)?;
                if b.members > 1024 {
                    return Err(CodecError::Pressure);
                }
                let Row::Group(group) = &mut b.backing.as_mut().unwrap().rows[self.states] else {
                    unreachable!()
                };
                group.state = State::Record(value);
                group.members = members;
                self.states += 1;
                None
            }
            KeyRef::Offset {
                group,
                topic,
                partition,
            } => {
                if self.states != self.groups || self.offset_group >= self.groups {
                    return Err(CodecError::Semantics);
                }
                let Row::Group(g) = &self
                    .builder
                    .as_ref()
                    .unwrap()
                    .backing
                    .as_ref()
                    .unwrap()
                    .rows[self.offset_group]
                else {
                    unreachable!()
                };
                if g.identity.get().id.bytes() != group {
                    self.offset_group += 1;
                    return Ok(false);
                }
                let count = if let Some(basis) = self.rebase.as_ref() {
                    let key = OffsetKey {
                        group: basis.order[self.offset_group],
                        topic,
                        partition,
                    };
                    let rows = basis.before.get().rows();
                    let first = rows.partition_point(|r| matches!(r, Row::Group(_)));
                    let last =
                        first + rows[first..].partition_point(|r| matches!(r, Row::Offset(_)));
                    let index = rows[first..last]
                        .binary_search_by_key(&key, |r| match r {
                            Row::Offset(o) => o.identity.get().key,
                            _ => unreachable!(),
                        })
                        .map_err(|_| CodecError::Identity)?;
                    let Row::Offset(old) = &rows[first + index] else {
                        unreachable!()
                    };
                    old.identity
                        .get()
                        ._count
                        .try_clone()
                        .map_err(|_| CodecError::Pressure)?
                } else {
                    let count = ctx
                        .counts()
                        .budget(Count::Offsets)
                        .try_reserve(Capacity::new(0, 1))
                        .map_err(|_| CodecError::Pressure)?;
                    LeasedArc::try_new(ctx.memory().pool(Pool::Coordinator), count)
                        .map_err(|_| CodecError::Pressure)?
                };
                let identity = LeasedArc::try_new(
                    ctx.memory().pool(Pool::Coordinator),
                    OffsetIdentity {
                        key: OffsetKey {
                            group: self.offset_group as u8,
                            topic,
                            partition,
                        },
                        _count: count,
                    },
                )
                .map_err(|_| CodecError::Pressure)?;
                Some(Row::Offset(OffsetRow {
                    identity,
                    value: self.slice(value.field_bytes())?,
                }))
            }
            KeyRef::TopicFence(topic) => {
                if self.states != self.groups {
                    return Err(CodecError::Semantics);
                }
                let fence = Fence {
                    operation: uuidv(value, 1, limits)?,
                    delete_revision: u64v(value, 2, limits)?,
                    version: u64v(value, 3, limits)?,
                    broker_time: i64v(value, 4, limits)?,
                    cleanup_complete: boolv(value, 5, limits)?,
                };
                let position = Coordinates {
                    source_generation: u64v(value, 6, limits)?,
                    group_sequence: u64v(value, 7, limits)?,
                    seal_end: u64v(value, 8, limits)?,
                    command_offset: i64v(value, 9, limits)?,
                    seal_c: i64v(value, 10, limits)?,
                };
                let receipt = LeasedArc::try_new(
                    ctx.memory().pool(Pool::Coordinator),
                    Receipt {
                        operation: fence.operation,
                        source_base: 0,
                        range: 0..0,
                        position: OnceLock::from(position),
                    },
                )
                .map_err(|_| CodecError::Pressure)?;
                Some(Row::Fence(FenceRow {
                    topic,
                    fence,
                    receipt,
                }))
            }
        };
        if let Some(row) = row {
            self.builder.as_mut().unwrap().push(row)?;
        }
        self.position += consumed;
        self.left -= 1;
        // Parsing the last canonical entry does not finish a live rebase: its
        // original slot order is restored by subsequent bounded turns.
        Ok(false)
    }
}
fn i32v(r: RecordRef<'_>, id: u16, l: Limits) -> Result<i32> {
    match r.field(id, l)? {
        ValueRef::I32(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn i64v(r: RecordRef<'_>, id: u16, l: Limits) -> Result<i64> {
    match r.field(id, l)? {
        ValueRef::I64(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn u64v(r: RecordRef<'_>, id: u16, l: Limits) -> Result<u64> {
    match r.field(id, l)? {
        ValueRef::U64(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn u8v(r: RecordRef<'_>, id: u16, l: Limits) -> Result<u8> {
    match r.field(id, l)? {
        ValueRef::U8(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn uuidv(r: RecordRef<'_>, id: u16, l: Limits) -> Result<[u8; 16]> {
    match r.field(id, l)? {
        ValueRef::Uuid(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}
fn boolv(r: RecordRef<'_>, id: u16, l: Limits) -> Result<bool> {
    match r.field(id, l)? {
        ValueRef::Bool(v) => Ok(v),
        _ => Err(CodecError::Semantics),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::creation::tests::{Fixture, check};
    fn error(e: impl std::fmt::Debug) -> WorkerError {
        WorkerError(format!("{e:?}"))
    }

    #[test]
    fn rebase_remaining_budget_refuses_before_source_or_row_allocations() {
        let fixture = Fixture::new();
        check(&fixture.0, 1, 7, 1, |ctx, _, _, _, _| async move {
            let mut owner = Owner::prepare(&ctx).map_err(error)?;
            let pool = ctx.memory().pool(Pool::Coordinator);
            let mut capture = owner.snapshot_capture(-1).map_err(error)?;
            while !capture.step(&ctx).map_err(error)? {
                yield_turn().await;
            }
            let (bytes, basis) = capture.finish_with_basis().map_err(error)?;
            let input = bytes
                .try_share(ctx.memory().pool(Pool::Checkpoint))
                .map_err(|(_, e)| error(e))?;
            let before = pool.used();
            let length = input.capacity();
            assert!(matches!(
                owner.snapshot_rebase(input, 0..length, (0, 1), basis, 0),
                Err(CodecError::Pressure)
            ));
            assert_eq!(
                pool.used().bytes,
                before.bytes - LeasedArc::<Root>::reference_charge().bytes,
                "fixed staging refusal allocated a Source or queued partial row backing"
            );
            assert_eq!(owner.committed().map_err(error)?.version(), 0);
            // Exact same semantic root remains eligible after the pressure is gone.
            let mut capture = owner.snapshot_capture(-1).map_err(error)?;
            while !capture.step(&ctx).map_err(error)? {
                yield_turn().await;
            }
            let (bytes, basis) = capture.finish_with_basis().map_err(error)?;
            let input = bytes
                .try_share(ctx.memory().pool(Pool::Checkpoint))
                .map_err(|(_, e)| error(e))?;
            let length = input.capacity();
            let mut restore = owner
                .snapshot_rebase(
                    input,
                    0..length,
                    (0, 1),
                    basis,
                    ctx.config().raw().limits.snapshot_staging_bytes,
                )
                .map_err(error)?;
            while !restore.step(&ctx).map_err(error)? {
                yield_turn().await;
            }
            let root = restore.finish_rebase(&ctx).map_err(error)?;
            assert!(owner.matches_rebased(&root, 0));
            owner.install_rebased(root, 0).map_err(|(_, e)| error(e))?;
            Ok(())
        });
    }
}
