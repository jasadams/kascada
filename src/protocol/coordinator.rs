//! Borrowed bounded assigned-offset schemas; no routing or mutation authority.
use super::codec::{Error, Reader, Writer};

#[derive(Clone, Copy)]
pub(crate) struct Request<'a> {
    pub key: i16,
    pub version: i16,
    pub correlation: i32,
    pub group: &'a str,
    pub key_type: u8,
    pub generation: i32,
    pub member: &'a str,
    pub instance: Option<&'a str>,
    pub stable: bool,
    pub all: bool,
    pub entries: usize,
    pub topics: usize,
    selection: &'a [u8],
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct Partition<'a> {
    pub topic: &'a str,
    pub topic_ordinal: usize,
    pub index: i32,
    pub offset: i64,
    pub epoch: i32,
    pub metadata: Option<&'a [u8]>,
}
async fn tags(r: &mut Reader<'_>) -> Result<(), Error> {
    let n = r.varint()? as usize;
    if n > r.input.len().saturating_sub(r.at) / 2 {
        return Err(Error::Invalid);
    }
    let mut previous = None;
    for _ in 0..n {
        let tag = r.varint()?;
        if previous.is_some_and(|old| old >= tag) {
            return Err(Error::Invalid);
        }
        previous = Some(tag);
        let size = r.varint()? as usize;
        r.take(size)?;
        turn().await;
    }
    Ok(())
}
fn metadata<'a>(r: &mut Reader<'a>) -> Result<Option<&'a [u8]>, Error> {
    let n = r.varint()?;
    if n == 0 {
        Ok(None)
    } else {
        r.take((n - 1) as usize).map(Some)
    }
}
async fn validate_text(mut bytes: &[u8]) -> Result<(), Error> {
    while !bytes.is_empty() {
        let mut n = bytes.len().min(65536);
        if n < bytes.len() {
            while n > 0 && bytes[n] & 0xc0 == 0x80 {
                n -= 1;
            }
        }
        if n == 0 || std::str::from_utf8(&bytes[..n]).is_err() {
            return Err(Error::Invalid);
        }
        bytes = &bytes[n..];
        if !bytes.is_empty() {
            crate::protocol::coordinator::turn().await;
        }
    }
    Ok(())
}
fn nullable_compact<'a>(r: &mut Reader<'a>) -> Result<Option<&'a str>, Error> {
    let n = r.varint()?;
    if n == 0 {
        return Ok(None);
    }
    if n > 32768 {
        return Err(Error::Invalid);
    }
    std::str::from_utf8(r.take((n - 1) as usize)?)
        .map(Some)
        .map_err(|_| Error::Invalid)
}
fn count(r: &mut Reader<'_>, max: usize) -> Result<usize, Error> {
    let n = r.varint()?.checked_sub(1).ok_or(Error::Invalid)? as usize;
    if n > max || n > r.input.len().saturating_sub(r.at) {
        return Err(Error::Invalid);
    }
    Ok(n)
}
impl<'a> Request<'a> {
    pub async fn decode(
        input: &'a [u8],
        max_topics: usize,
        max_entries: usize,
    ) -> Result<Self, Error> {
        let mut r = Reader { input, at: 0 };
        let key = r.i16()?;
        let version = r.i16()?;
        if !matches!((key, version), (10, 2 | 3) | (8, 8) | (9, 7)) {
            return Err(Error::Unsupported);
        }
        let correlation = r.i32()?;
        r.string(true)?;
        let flexible = version != 2;
        if flexible {
            tags(&mut r).await?;
        }
        let group = if flexible {
            nullable_compact(&mut r)?.ok_or(Error::Invalid)?
        } else {
            r.string(false)?.ok_or(Error::Invalid)?
        };
        let mut request = Self {
            key,
            version,
            correlation,
            group,
            key_type: 0,
            generation: -1,
            member: "",
            instance: None,
            stable: false,
            all: false,
            entries: 0,
            topics: 0,
            selection: &[],
        };
        if key == 10 {
            request.key_type = r.take(1)?[0];
        } else {
            if key == 8 {
                request.generation = r.i32()?;
                request.member = nullable_compact(&mut r)?.ok_or(Error::Invalid)?;
                request.instance = nullable_compact(&mut r)?;
            }
            let n = r.varint()?;
            request.all = n == 0 && key == 9;
            request.topics = if request.all {
                0
            } else {
                n.checked_sub(1).ok_or(Error::Invalid)? as usize
            };
            if request.topics > max_topics || request.topics > input.len().saturating_sub(r.at) {
                return Err(Error::Invalid);
            }
            let start = r.at;
            for _ in 0..request.topics {
                crate::protocol::coordinator::turn().await;
                nullable_compact(&mut r)?.ok_or(Error::Invalid)?;
                let parts = count(&mut r, max_entries.saturating_sub(request.entries))?;
                request.entries = request.entries.checked_add(parts).ok_or(Error::Invalid)?;
                for _ in 0..parts {
                    r.i32()?;
                    if key == 8 {
                        r.take(8)?;
                        r.i32()?;
                        if let Some(bytes) = metadata(&mut r)? {
                            validate_text(bytes).await?;
                        }
                        tags(&mut r).await?;
                    }
                    crate::protocol::coordinator::turn().await;
                }
                tags(&mut r).await?;
            }
            request.selection = &input[start..r.at];
            if key == 9 {
                request.stable = match r.take(1)?[0] {
                    0 => false,
                    1 => true,
                    _ => return Err(Error::Invalid),
                };
            }
        }
        if flexible {
            tags(&mut r).await?;
        }
        if r.at != input.len() {
            return Err(Error::Invalid);
        }
        Ok(request)
    }
    pub fn topic_names(self) -> TopicNames<'a> {
        TopicNames {
            reader: Reader {
                input: self.selection,
                at: 0,
            },
            remaining: self.topics,
            commit: self.key == 8,
        }
    }
    pub fn partitions(self) -> Partitions<'a> {
        Partitions {
            reader: Reader {
                input: self.selection,
                at: 0,
            },
            topics: self.topics,
            remaining: 0,
            topic: "",
            topic_ordinal: 0,
            commit: self.key == 8,
        }
    }
    pub fn find_response(
        self,
        broker: i32,
        host: &str,
        port: u16,
        error: i16,
        output: Option<&mut [u8]>,
    ) -> Result<usize, Error> {
        let mut w = Writer { output, at: 0 };
        let flexible = self.version == 3;
        w.i32(0)?;
        w.i32(self.correlation)?;
        if flexible {
            w.bytes(&[0])?;
        }
        w.i32(0)?;
        w.i16(error)?;
        if flexible {
            w.varint(0)?;
        } else {
            w.i16(-1)?;
        }
        w.i32(if error == 0 { broker } else { -1 })?;
        w.text(if error == 0 { host } else { "" }, flexible)?;
        w.i32(if error == 0 { i32::from(port) } else { -1 })?;
        if flexible {
            w.bytes(&[0])?;
        }
        let len = w.at;
        if let Some(output) = w.output {
            output[..4].copy_from_slice(
                &i32::try_from(len - 4)
                    .map_err(|_| Error::Invalid)?
                    .to_be_bytes(),
            );
        }
        Ok(len)
    }
}
pub(crate) struct Partitions<'a> {
    reader: Reader<'a>,
    topics: usize,
    remaining: usize,
    topic: &'a str,
    topic_ordinal: usize,
    commit: bool,
}
impl<'a> Partitions<'a> {
    pub async fn next(&mut self) -> Option<Partition<'a>> {
        // The complete borrowed selection was checked by Request::decode.
        while self.remaining == 0 {
            if self.topics == 0 {
                return None;
            }
            self.topic = self.reader.compact_string().ok()?;
            self.remaining = count(&mut self.reader, usize::MAX).ok()?;
            self.topics -= 1;
            self.topic_ordinal += 1;
            crate::protocol::coordinator::turn().await;
            if self.remaining == 0 {
                tags(&mut self.reader).await.ok()?;
            }
        }
        let index = self.reader.i32().ok()?;
        let (offset, epoch, metadata) = if self.commit {
            let offset = i64::from_be_bytes(self.reader.take(8).ok()?.try_into().ok()?);
            let epoch = self.reader.i32().ok()?;
            let metadata = metadata(&mut self.reader).ok()?;
            tags(&mut self.reader).await.ok()?;
            (offset, epoch, metadata)
        } else {
            (-1, -1, None)
        };
        self.remaining -= 1;
        if self.remaining == 0 {
            tags(&mut self.reader).await.ok()?;
        }
        Some(Partition {
            topic: self.topic,
            topic_ordinal: self.topic_ordinal - 1,
            index,
            offset,
            epoch,
            metadata,
        })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct ResultPartition<'a> {
    pub topic: &'a str,
    pub index: i32,
    pub error: i16,
    pub offset: i64,
    pub epoch: i32,
    pub metadata: Option<&'a [u8]>,
}
impl<'a> Request<'a> {
    /// Both the sizing pass and encoding pass cooperate between bounded fields.
    pub async fn offset_response(
        self,
        parts: &[ResultPartition<'_>],
        error: i16,
        output: Option<&mut [u8]>,
    ) -> Result<usize, Error> {
        let mut w = Writer { output, at: 0 };
        w.i32(0)?;
        w.i32(self.correlation)?;
        w.bytes(&[0])?;
        w.i32(0)?;
        let mut topics = self.topics;
        if self.all {
            topics = 0;
            for (index, part) in parts.iter().enumerate() {
                if index == 0 || parts[index - 1].topic != part.topic {
                    topics += 1;
                }
                turn().await;
            }
        }
        w.array(topics, true)?;
        let mut ordinal = 0;
        let mut selection = Reader {
            input: self.selection,
            at: 0,
        };
        for _ in 0..topics {
            let (name, count) = if self.all {
                let name = parts[ordinal].topic;
                let mut count = 0;
                while ordinal + count < parts.len() && parts[ordinal + count].topic == name {
                    count += 1;
                    turn().await;
                }
                (name, count)
            } else {
                let name = selection.compact_string()?;
                let n = count(&mut selection, parts.len())?;
                (name, n)
            };
            w.text(name, true)?;
            w.array(count, true)?;
            for _ in 0..count {
                if !self.all {
                    selection.i32()?;
                    if self.key == 8 {
                        selection.take(8)?;
                        selection.i32()?;
                        metadata(&mut selection)?;
                        tags(&mut selection).await?;
                    }
                }
                let part = parts.get(ordinal).ok_or(Error::Invalid)?;
                w.i32(part.index)?;
                if self.key == 9 {
                    w.bytes(&part.offset.to_be_bytes())?;
                    w.i32(part.epoch)?;
                    match part.metadata {
                        None => w.varint(0)?,
                        Some(bytes) => {
                            w.varint(u32::try_from(bytes.len() + 1).map_err(|_| Error::Invalid)?)?;
                            w.bytes(bytes)?;
                        }
                    }
                }
                w.i16(if error == 0 { part.error } else { error })?;
                w.bytes(&[0])?;
                ordinal += 1;
                crate::protocol::coordinator::turn().await;
            }
            if !self.all {
                tags(&mut selection).await?;
            }
            w.bytes(&[0])?;
            crate::protocol::coordinator::turn().await;
        }
        if self.key == 9 {
            w.i16(error)?;
        }
        w.bytes(&[0])?;
        let len = w.at;
        if let Some(output) = w.output {
            output[..4].copy_from_slice(
                &i32::try_from(len - 4)
                    .map_err(|_| Error::Invalid)?
                    .to_be_bytes(),
            );
        }
        Ok(len)
    }
}

/// One cooperative turn shared only by this protocol adapter and its owner lane.
pub(crate) async fn turn() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

pub(crate) struct TopicNames<'a> {
    reader: Reader<'a>,
    remaining: usize,
    commit: bool,
}
impl<'a> TopicNames<'a> {
    pub async fn next(&mut self) -> Option<&'a str> {
        if self.remaining == 0 {
            return None;
        }
        let topic = self.reader.compact_string().ok()?;
        let n = count(&mut self.reader, usize::MAX).ok()?;
        for _ in 0..n {
            self.reader.i32().ok()?;
            if self.commit {
                self.reader.take(8).ok()?;
                self.reader.i32().ok()?;
                metadata(&mut self.reader).ok()?;
                tags(&mut self.reader).await.ok()?;
            }
            turn().await;
        }
        tags(&mut self.reader).await.ok()?;
        self.remaining -= 1;
        turn().await;
        Some(topic)
    }
}
