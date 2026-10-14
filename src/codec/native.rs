//! Native magic-2 validation, with immutable input and caller-funded workspace.
//! Each step charges every scanned/copied byte, plus a conservative 32-byte work
//! allowance per fixed parser transition. No allocation, UTF-8 conversion, or
//! per-record model is hidden here. This codec is not an append/recovery engine.
use xxhash_rust::xxh32::{Xxh32, xxh32};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeError {
    Framing,
    Magic,
    Attributes,
    Limit,
    Crc,
    Producer,
    Count,
    Record,
    Timestamp,
    Lz4,
    Lz4Checksum,
    Workspace,
    InvalidBudget,
    State,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeMode {
    Producer,
    Stored,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeCompression {
    None,
    Lz4,
}
#[derive(Clone, Copy, Debug)]
pub struct NativeLimits {
    pub native_bytes: usize,
    pub expanded_bytes: usize,
    pub records: u32,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NativeSummary {
    header: [u8; 61],
    mode: NativeMode,
    records: u32,
    last_offset_delta: i32,
    base_timestamp: i64,
    max_timestamp: i64,
    header_max_timestamp: i64,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    last_sequence: i32,
    compression: NativeCompression,
    crc32c: u32,
    native_bytes: usize,
    expanded_bytes: usize,
}
impl NativeSummary {
    pub fn records(&self) -> u32 {
        self.records
    }
    pub fn last_offset_delta(&self) -> i32 {
        self.last_offset_delta
    }
    pub fn base_timestamp(&self) -> i64 {
        self.base_timestamp
    }
    pub fn max_timestamp(&self) -> i64 {
        self.max_timestamp
    }
    pub fn header_max_timestamp(&self) -> i64 {
        self.header_max_timestamp
    }
    pub fn producer_id(&self) -> i64 {
        self.producer_id
    }
    pub fn producer_epoch(&self) -> i16 {
        self.producer_epoch
    }
    pub fn base_sequence(&self) -> i32 {
        self.base_sequence
    }
    pub fn last_sequence(&self) -> i32 {
        self.last_sequence
    }
    pub fn compression(&self) -> NativeCompression {
        self.compression
    }
    pub fn crc32c(&self) -> u32 {
        self.crc32c
    }
    pub fn native_bytes(&self) -> usize {
        self.native_bytes
    }
    pub fn expanded_bytes(&self) -> usize {
        self.expanded_bytes
    }
    /// Checked Stored-mode header fields for source replay. Native CRC excludes
    /// these fields; framing/source continuity must still bind them. Producer
    /// validation does not supply a stored position or mutation authority.
    pub fn stored_position(&self) -> Option<(i64, i32)> {
        (self.mode == NativeMode::Stored).then(|| (i64be(&self.header, 0), i32be(&self.header, 12)))
    }
}
#[derive(Clone, Copy, Debug)]
pub struct NativeStep {
    pub bytes: usize,
    pub records: u32,
    pub summary: Option<NativeSummary>,
}
fn i32be(b: &[u8], p: usize) -> i32 {
    i32::from_be_bytes(b[p..p + 4].try_into().unwrap())
}
fn i64be(b: &[u8], p: usize) -> i64 {
    i64::from_be_bytes(b[p..p + 8].try_into().unwrap())
}
fn u32le(b: &[u8], p: usize) -> u32 {
    u32::from_le_bytes(b[p..p + 4].try_into().unwrap())
}
fn add(n: usize, m: usize) -> Result<usize, NativeError> {
    n.checked_add(m).ok_or(NativeError::Limit)
}
/// Kafka sequence arithmetic is modulo 2^31, not signed wrapping addition.
pub fn increment_sequence(base: i32, delta: u32) -> Result<i32, NativeError> {
    if base < 0 {
        return Err(NativeError::Producer);
    }
    Ok(((base as u64 + delta as u64) % (1u64 << 31)) as i32)
}
#[derive(Clone, Copy, Debug)]
enum Phase {
    Crc,
    Frame,
    Records,
    Done,
}
#[derive(Clone, Copy, Debug)]
enum FrameStage {
    Header,
    Block,
    Token,
    LiteralExtension,
    Literal,
    Offset,
    MatchExtension,
    Match,
    Checksum,
    End,
}
struct Frame {
    stage: FrameStage,
    pos: usize,
    output: usize,
    block_start: usize,
    block_end: usize,
    block_max: usize,
    raw: bool,
    flags: u8,
    declared: Option<u64>,
    token: u8,
    remaining: usize,
    offset: usize,
    literal_start: usize,
    last_match_start: Option<usize>,
    block_hash: Xxh32,
    content_hash: Xxh32,
}
impl Frame {
    fn new() -> Self {
        Self {
            stage: FrameStage::Header,
            pos: 61,
            output: 0,
            block_start: 0,
            block_end: 0,
            block_max: 0,
            raw: false,
            flags: 0,
            declared: None,
            token: 0,
            remaining: 0,
            offset: 0,
            literal_start: 0,
            last_match_start: None,
            block_hash: Xxh32::new(0),
            content_hash: Xxh32::new(0),
        }
    }
    fn take(&mut self, input: &[u8]) -> Result<u8, NativeError> {
        if self.pos >= self.block_end {
            return Err(NativeError::Lz4);
        }
        let byte = input[self.pos];
        self.pos += 1;
        self.block_hash.update(&[byte]);
        Ok(byte)
    }
    fn extend(&mut self, n: usize, capacity: usize) -> Result<(), NativeError> {
        self.remaining = add(self.remaining, n)?;
        if self.remaining > capacity.saturating_sub(self.output) {
            return Err(NativeError::Limit);
        }
        Ok(())
    }
    fn fixed(&mut self, input: &[u8], out: &mut [u8], cap: usize) -> Result<(), NativeError> {
        match self.stage {
            FrameStage::Header => {
                if input.len().saturating_sub(self.pos) < 7 || u32le(input, self.pos) != 0x184d2204
                {
                    return Err(NativeError::Lz4);
                }
                let start = self.pos + 4;
                self.flags = input[start];
                let bd = input[start + 1];
                // v1, independent blocks, no reserved bits/dictionary. Magic-0's
                // historical incorrect descriptor checksum is not magic-2 scope.
                if self.flags & 0xe3 != 0x60
                    || bd & 0x8f != 0
                    || !(4..=7).contains(&((bd >> 4) & 7))
                {
                    return Err(NativeError::Lz4);
                }
                self.block_max = 1usize << (((bd >> 4) & 7) * 2 + 8);
                let end = start + 2 + if self.flags & 8 != 0 { 8 } else { 0 };
                if end >= input.len() {
                    return Err(NativeError::Lz4);
                }
                if self.flags & 8 != 0 {
                    let size = u64::from_le_bytes(input[start + 2..end].try_into().unwrap());
                    if size > cap as u64 {
                        return Err(NativeError::Limit);
                    }
                    self.declared = Some(size);
                }
                if input[end] != ((xxh32(&input[start..end], 0) >> 8) & 255) as u8 {
                    return Err(NativeError::Lz4Checksum);
                }
                self.pos = end + 1;
                self.stage = FrameStage::Block;
            }
            FrameStage::Block => {
                if input.len().saturating_sub(self.pos) < 4 {
                    return Err(NativeError::Lz4);
                }
                let size = u32le(input, self.pos);
                self.pos += 4;
                if size == 0 {
                    self.stage = FrameStage::End;
                    return Ok(());
                }
                self.raw = size & 0x80000000 != 0;
                let size = (size & 0x7fffffff) as usize;
                if size == 0 || size > self.block_max {
                    return Err(NativeError::Lz4);
                }
                self.block_end = add(self.pos, size)?;
                if self.block_end > input.len() {
                    return Err(NativeError::Lz4);
                }
                self.block_start = self.output;
                self.literal_start = self.output;
                self.last_match_start = None;
                self.block_hash.reset(0);
                self.remaining = if self.raw { size } else { 0 };
                if self.raw && size > cap.saturating_sub(self.output) {
                    return Err(NativeError::Limit);
                }
                self.stage = if self.raw {
                    FrameStage::Literal
                } else {
                    FrameStage::Token
                };
            }
            FrameStage::Token => {
                self.token = self.take(input)?;
                self.remaining = 0;
                self.literal_start = self.output;
                self.extend((self.token >> 4) as usize, cap)?;
                self.stage = if self.token >> 4 == 15 {
                    FrameStage::LiteralExtension
                } else {
                    FrameStage::Literal
                };
            }
            FrameStage::LiteralExtension => {
                let b = self.take(input)?;
                self.extend(b as usize, cap)?;
                if b != 255 {
                    self.stage = FrameStage::Literal;
                }
            }
            FrameStage::Offset => {
                let low = self.take(input)?;
                let high = self.take(input)?;
                self.offset = u16::from_le_bytes([low, high]) as usize;
                if self.offset == 0 || self.offset > self.output - self.block_start {
                    return Err(NativeError::Lz4);
                }
                self.last_match_start = Some(self.output);
                self.remaining = 0;
                self.extend((self.token & 15) as usize + 4, cap)?;
                self.stage = if self.token & 15 == 15 {
                    FrameStage::MatchExtension
                } else {
                    FrameStage::Match
                };
            }
            FrameStage::MatchExtension => {
                let b = self.take(input)?;
                self.extend(b as usize, cap)?;
                if b != 255 {
                    self.stage = FrameStage::Match;
                }
            }
            FrameStage::Checksum => {
                if self.output - self.block_start > self.block_max {
                    return Err(NativeError::Lz4);
                }
                // LZ4 block-format termination conditions, not an optimization:
                // final >=5 literals (unless whole block smaller), last match
                // starts >=12 bytes before end. Historical decoders rely on it.
                if !self.raw
                    && ((self.output - self.block_start >= 5
                        && self.output - self.literal_start < 5)
                        || self
                            .last_match_start
                            .is_some_and(|start| self.output - start < 12))
                {
                    return Err(NativeError::Lz4);
                }
                if self.flags & 16 != 0 {
                    if input.len().saturating_sub(self.pos) < 4 {
                        return Err(NativeError::Lz4);
                    }
                    if u32le(input, self.pos) != self.block_hash.digest() {
                        return Err(NativeError::Lz4Checksum);
                    }
                    self.pos += 4;
                }
                self.stage = FrameStage::Block;
            }
            FrameStage::End => {
                if self.flags & 4 != 0 {
                    if input.len().saturating_sub(self.pos) < 4 {
                        return Err(NativeError::Lz4);
                    }
                    if u32le(input, self.pos) != self.content_hash.digest() {
                        return Err(NativeError::Lz4Checksum);
                    }
                    self.pos += 4;
                }
                if self.pos != input.len() || self.declared.is_some_and(|s| s != self.output as u64)
                {
                    return Err(NativeError::Lz4);
                }
            }
            FrameStage::Literal | FrameStage::Match => {
                let _ = out;
                return Err(NativeError::State);
            }
        }
        Ok(())
    }
    fn copy(&mut self, input: &[u8], out: &mut [u8], budget: usize) -> Result<usize, NativeError> {
        let weight = if matches!(self.stage, FrameStage::Literal) {
            3
        } else {
            2
        };
        if self.remaining > 0 && budget < weight {
            return Ok(0);
        }
        let n = self.remaining.min(budget / weight);
        if n == 0 {
            self.stage = match self.stage {
                FrameStage::Literal if self.pos == self.block_end => FrameStage::Checksum,
                FrameStage::Literal if !self.raw => FrameStage::Offset,
                FrameStage::Match => FrameStage::Token,
                _ => return Err(NativeError::Lz4),
            };
            return Ok(0);
        }
        if n > out.len().saturating_sub(self.output)
            || self.output + n - self.block_start > self.block_max
        {
            return Err(NativeError::Limit);
        }
        let start = self.output;
        match self.stage {
            FrameStage::Literal => {
                if n > self.block_end.saturating_sub(self.pos) {
                    return Err(NativeError::Lz4);
                }
                out[start..start + n].copy_from_slice(&input[self.pos..self.pos + n]);
                self.block_hash.update(&input[self.pos..self.pos + n]);
                self.pos += n;
            }
            FrameStage::Match => {
                // Forward byte copying deliberately permits overlapping matches.
                for i in start..start + n {
                    out[i] = out[i - self.offset];
                }
            }
            _ => return Err(NativeError::State),
        }
        self.content_hash.update(&out[start..start + n]);
        self.output += n;
        self.remaining -= n;
        Ok(n * weight)
    }
}
#[derive(Clone, Copy, Debug)]
enum Field {
    Length,
    Attribute,
    Timestamp,
    Offset,
    KeyLength,
    Key,
    ValueLength,
    Value,
    HeaderCount,
    HeaderKeyLength,
    HeaderKey,
    HeaderValueLength,
    HeaderValue,
}
struct Records {
    pos: usize,
    end: usize,
    field: Field,
    count: u32,
    headers: u32,
    skip: usize,
    var: u64,
    var_bytes: u8,
    timestamp: i64,
    max: i64,
}
impl Records {
    fn new(pos: usize) -> Self {
        Self {
            pos,
            end: 0,
            field: Field::Length,
            count: 0,
            headers: 0,
            skip: 0,
            var: 0,
            var_bytes: 0,
            timestamp: 0,
            max: i64::MIN,
        }
    }
    fn read_var(&mut self, b: &[u8], wide: bool) -> Result<Option<i64>, NativeError> {
        let end = if matches!(self.field, Field::Length) {
            b.len()
        } else {
            self.end
        };
        if self.pos >= end || self.pos >= b.len() {
            return Err(NativeError::Record);
        }
        let byte = b[self.pos];
        self.pos += 1;
        let limit = if wide { 10 } else { 5 };
        if self.var_bytes >= limit
            || (self.var_bytes == limit - 1 && byte & if wide { 0xfe } else { 0xf0 } != 0)
        {
            return Err(NativeError::Record);
        }
        self.var |= ((byte & 127) as u64) << (7 * self.var_bytes);
        self.var_bytes += 1;
        if byte & 128 != 0 {
            return Ok(None);
        }
        let n = ((self.var >> 1) as i64) ^ (-((self.var & 1) as i64));
        self.var = 0;
        self.var_bytes = 0;
        Ok(Some(n))
    }
    fn skip_field(&mut self, len: i64, next: Field) -> Result<(), NativeError> {
        self.skip = if len < 0 {
            0
        } else {
            usize::try_from(len).map_err(|_| NativeError::Record)?
        };
        if self.skip > self.end.saturating_sub(self.pos) {
            return Err(NativeError::Record);
        }
        self.field = next;
        Ok(())
    }
    fn header_done(&mut self) -> Result<bool, NativeError> {
        if self.headers > 0 {
            self.headers -= 1;
        }
        if self.headers > 0 {
            self.field = Field::HeaderKeyLength;
            return Ok(false);
        }
        if self.pos != self.end {
            return Err(NativeError::Record);
        }
        self.max = self.max.max(self.timestamp);
        self.count += 1;
        self.field = Field::Length;
        Ok(true)
    }
    fn fixed(&mut self, b: &[u8], base: i64) -> Result<bool, NativeError> {
        match self.field {
            Field::Attribute => {
                if self.pos >= self.end {
                    return Err(NativeError::Record);
                }
                self.pos += 1;
                // Kafka DefaultRecord preserves this byte; no invented filter.
                self.field = Field::Timestamp;
            }
            Field::Key if self.skip == 0 => self.field = Field::ValueLength,
            Field::Value if self.skip == 0 => self.field = Field::HeaderCount,
            Field::HeaderKey if self.skip == 0 => self.field = Field::HeaderValueLength,
            Field::HeaderValue if self.skip == 0 => return self.header_done(),
            Field::Key | Field::Value | Field::HeaderKey | Field::HeaderValue => {
                return Err(NativeError::State);
            }
            field => {
                let Some(n) = self.read_var(b, matches!(field, Field::Timestamp))? else {
                    return Ok(false);
                };
                match field {
                    Field::Length => {
                        if n < 0 {
                            return Err(NativeError::Record);
                        }
                        self.end = add(self.pos, n as usize)?;
                        if self.end > b.len() {
                            return Err(NativeError::Record);
                        }
                        self.field = Field::Attribute;
                    }
                    Field::Timestamp => {
                        self.timestamp = base.checked_add(n).ok_or(NativeError::Timestamp)?;
                        self.field = Field::Offset;
                    }
                    Field::Offset => {
                        if n != self.count as i64 {
                            return Err(NativeError::Record);
                        }
                        self.field = Field::KeyLength;
                    }
                    Field::KeyLength => self.skip_field(n, Field::Key)?,
                    Field::ValueLength => self.skip_field(n, Field::Value)?,
                    Field::HeaderCount => {
                        if n < 0 || n as usize > self.end.saturating_sub(self.pos) {
                            return Err(NativeError::Record);
                        }
                        self.headers = n as u32;
                        if n == 0 {
                            return self.header_done();
                        }
                        self.field = Field::HeaderKeyLength;
                    }
                    Field::HeaderKeyLength => {
                        if n < 0 {
                            return Err(NativeError::Record);
                        }
                        self.skip_field(n, Field::HeaderKey)?;
                    }
                    Field::HeaderValueLength => self.skip_field(n, Field::HeaderValue)?,
                    _ => return Err(NativeError::State),
                }
            }
        }
        Ok(false)
    }
}
pub struct NativeValidator {
    limits: NativeLimits,
    summary: NativeSummary,
    phase: Phase,
    crc_cursor: usize,
    crc: u32,
    frame: Frame,
    records: Records,
    timestamp_target: Option<i64>,
    timestamp_match: Option<(u32, i64)>,
}
impl NativeValidator {
    pub fn new(input: &[u8], limits: NativeLimits, mode: NativeMode) -> Result<Self, NativeError> {
        if input.len() < 61 || input.len() > limits.native_bytes {
            return Err(NativeError::Limit);
        }
        let length = i32be(input, 8);
        if length < 49 || add(12, length as usize)? != input.len() {
            return Err(NativeError::Framing);
        }
        if input[16] != 2 {
            return Err(NativeError::Magic);
        }
        let attributes = u16::from_be_bytes(input[21..23].try_into().unwrap());
        let compression = match attributes {
            0 => NativeCompression::None,
            3 => NativeCompression::Lz4,
            _ => return Err(NativeError::Attributes),
        };
        if matches!(mode, NativeMode::Producer) && i64be(input, 0) != 0 {
            return Err(NativeError::Framing);
        }
        if matches!(mode, NativeMode::Stored) && (i64be(input, 0) < 0 || i32be(input, 12) < 0) {
            return Err(NativeError::Framing);
        }
        let count = i32be(input, 57);
        let delta = i32be(input, 23);
        if count <= 0
            || count as u32 > limits.records
            || delta < 0
            || delta as i64 + 1 != count as i64
        {
            return Err(NativeError::Count);
        }
        if matches!(mode, NativeMode::Stored) && i64be(input, 0).checked_add(count as i64).is_none()
        {
            return Err(NativeError::Framing);
        }
        let pid = i64be(input, 43);
        let epoch = i16::from_be_bytes(input[51..53].try_into().unwrap());
        let sequence = i32be(input, 53);
        if !((pid == -1 && epoch == -1 && sequence == -1)
            || (pid >= 0 && epoch >= 0 && sequence >= 0))
        {
            return Err(NativeError::Producer);
        }
        let summary = NativeSummary {
            header: input[..61].try_into().unwrap(),
            mode,
            records: count as u32,
            last_offset_delta: delta,
            base_timestamp: i64be(input, 27),
            max_timestamp: i64::MIN,
            header_max_timestamp: i64be(input, 35),
            producer_id: pid,
            producer_epoch: epoch,
            base_sequence: sequence,
            last_sequence: if sequence < 0 {
                -1
            } else {
                increment_sequence(sequence, delta as u32)?
            },
            compression,
            crc32c: u32::from_be_bytes(input[17..21].try_into().unwrap()),
            native_bytes: input.len(),
            expanded_bytes: if compression == NativeCompression::None {
                input.len() - 61
            } else {
                0
            },
        };
        if summary.expanded_bytes > limits.expanded_bytes {
            return Err(NativeError::Limit);
        }
        Ok(Self {
            limits,
            summary,
            phase: Phase::Crc,
            crc_cursor: 21,
            crc: 0,
            frame: Frame::new(),
            timestamp_target: None,
            timestamp_match: None,
            records: Records::new(if compression == NativeCompression::None {
                61
            } else {
                0
            }),
        })
    }
    /// Project the first matching record while still validating the full batch.
    /// Set before the first step; results are usable only after completed validation.
    pub fn seek_timestamp(&mut self, target: i64) {
        self.timestamp_target = Some(target);
    }
    pub fn timestamp_match(&self) -> Option<(u32, i64)> {
        matches!(self.phase, Phase::Done)
            .then_some(self.timestamp_match)
            .flatten()
    }
    pub fn workspace_len(&self) -> usize {
        if self.summary.compression == NativeCompression::Lz4 {
            self.limits.expanded_bytes
        } else {
            0
        }
    }
    /// `input` must be the same immutable bytes supplied to new. Workspace belongs
    /// exclusively to this validation; it is never exposed as canonical records.
    pub fn step(
        &mut self,
        input: &[u8],
        workspace: &mut [u8],
        max_bytes: usize,
        max_records: u32,
    ) -> Result<NativeStep, NativeError> {
        if max_bytes < 64 || max_records == 0 {
            return Err(NativeError::InvalidBudget);
        }
        if input.len() != self.summary.native_bytes {
            return Err(NativeError::State);
        }
        if workspace.len() < self.workspace_len() {
            return Err(NativeError::Workspace);
        }
        let mut bytes = 0;
        let mut records = 0;
        while bytes + 32 <= max_bytes && records < max_records {
            bytes += 32; // Conservative fixed-transition/header/varint allowance.
            match self.phase {
                Phase::Crc => {
                    let end =
                        self.crc_cursor + (input.len() - self.crc_cursor).min(max_bytes - bytes);
                    self.crc = crc32c::crc32c_append(self.crc, &input[self.crc_cursor..end]);
                    bytes += end - self.crc_cursor;
                    self.crc_cursor = end;
                    if end == input.len() {
                        if self.crc != self.summary.crc32c {
                            return Err(NativeError::Crc);
                        }
                        self.phase = if self.summary.compression == NativeCompression::Lz4 {
                            Phase::Frame
                        } else {
                            Phase::Records
                        };
                    }
                }
                Phase::Frame => {
                    if matches!(self.frame.stage, FrameStage::Literal | FrameStage::Match) {
                        bytes += self.frame.copy(input, workspace, max_bytes - bytes)?;
                    } else {
                        let ended = matches!(self.frame.stage, FrameStage::End);
                        self.frame
                            .fixed(input, workspace, self.limits.expanded_bytes)?;
                        if ended {
                            self.summary.expanded_bytes = self.frame.output;
                            self.phase = Phase::Records;
                        }
                    }
                }
                Phase::Records => {
                    let b = if self.summary.compression == NativeCompression::None {
                        input
                    } else {
                        &workspace[..self.frame.output]
                    };
                    if self.records.count == self.summary.records {
                        if self.records.pos != b.len() {
                            return Err(NativeError::Record);
                        }
                        self.summary.max_timestamp = self.records.max;
                        if self.summary.mode == NativeMode::Stored
                            && self.summary.max_timestamp != self.summary.header_max_timestamp
                        {
                            return Err(NativeError::Timestamp);
                        }
                        self.phase = Phase::Done;
                        continue;
                    }
                    if self.records.skip > 0 {
                        let n = self.records.skip.min(max_bytes - bytes);
                        self.records.pos += n;
                        self.records.skip -= n;
                        bytes += n;
                    } else if self.records.fixed(b, self.summary.base_timestamp)? {
                        if self.timestamp_match.is_none()
                            && self
                                .timestamp_target
                                .is_some_and(|t| self.records.timestamp >= t)
                        {
                            self.timestamp_match =
                                Some((self.records.count - 1, self.records.timestamp));
                        }
                        records += 1;
                    }
                }
                Phase::Done => {
                    return Ok(NativeStep {
                        bytes,
                        records,
                        summary: Some(self.summary),
                    });
                }
            }
        }
        Ok(NativeStep {
            bytes,
            records,
            summary: if matches!(self.phase, Phase::Done) {
                Some(self.summary)
            } else {
                None
            },
        })
    }
}

/// Fixed header plan, never a second native writer or a partial input mutation.
/// The opaque summary and immutable source must come from the same validation.
/// CRC rechecking detects accidental substitution; CRC is not authentication.
pub struct NativeHeaderMutation {
    header: [u8; 61],
    cursor: usize,
    original_crc: u32,
    assigned_crc: u32,
    expected_crc: u32,
    length: usize,
}
#[derive(Clone, Copy, Debug)]
pub struct NativeHeaderStep {
    pub bytes: usize,
    pub header: Option<[u8; 61]>,
}
impl NativeHeaderMutation {
    pub fn new(
        input: &[u8],
        summary: &NativeSummary,
        base_offset: i64,
        leader_epoch: i32,
    ) -> Result<Self, NativeError> {
        if summary.mode != NativeMode::Producer
            || input.len() != summary.native_bytes
            || input.get(..61) != Some(summary.header.as_slice())
        {
            return Err(NativeError::State);
        }
        if base_offset < 0
            || leader_epoch < 0
            || base_offset.checked_add(summary.records as i64).is_none()
        {
            return Err(NativeError::Framing);
        }
        let mut header = summary.header;
        header[..8].copy_from_slice(&base_offset.to_be_bytes());
        header[12..16].copy_from_slice(&leader_epoch.to_be_bytes());
        header[35..43].copy_from_slice(&summary.max_timestamp.to_be_bytes());
        Ok(Self {
            header,
            cursor: 21,
            original_crc: 0,
            assigned_crc: 0,
            expected_crc: summary.crc32c,
            length: input.len(),
        })
    }
    pub fn step(
        &mut self,
        input: &[u8],
        max_bytes: usize,
    ) -> Result<NativeHeaderStep, NativeError> {
        if max_bytes < 64 {
            return Err(NativeError::InvalidBudget);
        }
        if input.len() != self.length {
            return Err(NativeError::State);
        }
        let n = (max_bytes / 2).min(input.len() - self.cursor);
        let end = self.cursor + n;
        self.original_crc = crc32c::crc32c_append(self.original_crc, &input[self.cursor..end]);
        let mut pos = self.cursor;
        // All changed CRC-covered bytes reside in the fixed header. Split at61.
        if pos < 61 {
            let stop = end.min(61);
            self.assigned_crc = crc32c::crc32c_append(self.assigned_crc, &self.header[pos..stop]);
            pos = stop;
        }
        if pos < end {
            self.assigned_crc = crc32c::crc32c_append(self.assigned_crc, &input[pos..end]);
        }
        self.cursor = end;
        if end == self.length {
            if self.original_crc != self.expected_crc {
                return Err(NativeError::Crc);
            }
            self.header[17..21].copy_from_slice(&self.assigned_crc.to_be_bytes());
            Ok(NativeHeaderStep {
                bytes: n * 2,
                header: Some(self.header),
            })
        } else {
            Ok(NativeHeaderStep {
                bytes: n * 2,
                header: None,
            })
        }
    }
}
