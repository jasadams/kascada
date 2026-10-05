//! Versioned storage primitives. No append, recovery or acknowledgement path.
//! Large payload processing must use bounded work on charged immutable buffers.
pub mod coordinator;
pub mod envelope;
pub mod framing_scan;
pub mod native;
pub mod state;
pub mod storage_encode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodecError {
    Truncated,
    Trailing,
    Length,
    Overflow,
    Magic,
    Version,
    Flags,
    Reserved,
    Checksum,
    Identity,
    Order,
    MissingField,
    UnknownRequired,
    Semantics,
    Pressure,
}
impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid codec: {self:?}")
    }
}
impl std::error::Error for CodecError {}
pub type Result<T> = std::result::Result<T, CodecError>;

/// Exact size of one uncompressed magic-2 internal record with non-null key and
/// value, no headers, timestamp/offset delta0. Includes the full native header.
/// This is a size plan, not a Kafka serializer or authority to split a vector.
pub fn internal_batch_size(key_len: usize, value_len: usize) -> Result<usize> {
    fn varint_size(n: usize) -> Result<usize> {
        let n = i32::try_from(n).map_err(|_| CodecError::Length)? as u32;
        let encoded = n.checked_mul(2).ok_or(CodecError::Overflow)?;
        Ok(((32 - encoded.leading_zeros()).max(1) as usize).div_ceil(7))
    }
    let key_prefix = varint_size(key_len)?;
    let value_prefix = varint_size(value_len)?;
    let body = 4usize
        .checked_add(key_prefix)
        .and_then(|n| n.checked_add(key_len))
        .and_then(|n| n.checked_add(value_prefix))
        .and_then(|n| n.checked_add(value_len))
        .ok_or(CodecError::Overflow)?;
    61usize
        .checked_add(varint_size(body)?)
        .and_then(|n| n.checked_add(body))
        .ok_or(CodecError::Overflow)
}

/// Borrowed, allocation-free little-endian reader.
pub struct Reader<'a> {
    bytes: &'a [u8],
    position: usize,
}
impl<'a> Reader<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }
    pub fn position(&self) -> usize {
        self.position
    }
    pub fn remaining(&self) -> usize {
        self.bytes.len() - self.position
    }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.position.checked_add(n).ok_or(CodecError::Overflow)?;
        let bytes = self
            .bytes
            .get(self.position..end)
            .ok_or(CodecError::Truncated)?;
        self.position = end;
        Ok(bytes)
    }
    pub fn finish(self) -> Result<()> {
        if self.remaining() == 0 {
            Ok(())
        } else {
            Err(CodecError::Trailing)
        }
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
}

/// Writes into caller-owned, already charged storage; never grows a buffer.
pub struct Writer<'a> {
    bytes: &'a mut [u8],
    position: usize,
}
impl<'a> Writer<'a> {
    pub fn new(bytes: &'a mut [u8]) -> Self {
        Self { bytes, position: 0 }
    }
    pub fn position(&self) -> usize {
        self.position
    }
    pub fn remaining(&self) -> usize {
        self.bytes.len() - self.position
    }
    pub fn put(&mut self, bytes: &[u8]) -> Result<()> {
        let end = self
            .position
            .checked_add(bytes.len())
            .ok_or(CodecError::Overflow)?;
        self.bytes
            .get_mut(self.position..end)
            .ok_or(CodecError::Length)?
            .copy_from_slice(bytes);
        self.position = end;
        Ok(())
    }
    pub fn finish(self) -> Result<usize> {
        Ok(self.position)
    }
    pub fn u8(&mut self, v: u8) -> Result<()> {
        self.put(&[v])
    }
    pub fn u16(&mut self, v: u16) -> Result<()> {
        self.put(&v.to_le_bytes())
    }
    pub fn i16(&mut self, v: i16) -> Result<()> {
        self.put(&v.to_le_bytes())
    }
    pub fn u32(&mut self, v: u32) -> Result<()> {
        self.put(&v.to_le_bytes())
    }
    pub fn i32(&mut self, v: i32) -> Result<()> {
        self.put(&v.to_le_bytes())
    }
    pub fn u64(&mut self, v: u64) -> Result<()> {
        self.put(&v.to_le_bytes())
    }
    pub fn i64(&mut self, v: i64) -> Result<()> {
        self.put(&v.to_le_bytes())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Field<'a> {
    pub id: u16,
    pub required: bool,
    pub bytes: &'a [u8],
}
/// One bounded field per iteration. Typed consumers reject unknown required IDs.
pub struct FieldIter<'a> {
    reader: Reader<'a>,
    previous: Option<u16>,
    failed: bool,
}
impl<'a> FieldIter<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            reader: Reader::new(bytes),
            previous: None,
            failed: false,
        }
    }
    fn next_field(&mut self) -> Result<Field<'a>> {
        let id = self.reader.u16()?;
        let flags = self.reader.u16()?;
        if flags > 1 {
            return Err(CodecError::Flags);
        }
        if id == 0 || self.previous.is_some_and(|p| id <= p) {
            return Err(CodecError::Order);
        }
        let len = usize::try_from(self.reader.u32()?).map_err(|_| CodecError::Overflow)?;
        let bytes = self.reader.take(len)?;
        self.previous = Some(id);
        Ok(Field {
            id,
            required: flags == 1,
            bytes,
        })
    }
}
impl<'a> Iterator for FieldIter<'a> {
    type Item = Result<Field<'a>>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed || self.reader.remaining() == 0 {
            return None;
        }
        let result = self.next_field();
        self.failed = result.is_err();
        Some(result)
    }
}
pub struct FieldWriter<'a> {
    writer: Writer<'a>,
    previous: Option<u16>,
}
impl<'a> FieldWriter<'a> {
    pub fn new(bytes: &'a mut [u8]) -> Self {
        Self {
            writer: Writer::new(bytes),
            previous: None,
        }
    }
    pub fn field(&mut self, id: u16, required: bool, bytes: &[u8]) -> Result<()> {
        if id == 0 || self.previous.is_some_and(|p| id <= p) {
            return Err(CodecError::Order);
        }
        let len = u32::try_from(bytes.len()).map_err(|_| CodecError::Overflow)?;
        if bytes.len().checked_add(8).ok_or(CodecError::Overflow)? > self.writer.remaining() {
            return Err(CodecError::Length);
        }
        self.writer.u16(id)?;
        self.writer.u16(u16::from(required))?;
        self.writer.u32(len)?;
        self.writer.put(bytes)?;
        self.previous = Some(id);
        Ok(())
    }
    pub fn finish(self) -> Result<usize> {
        self.writer.finish()
    }
}
