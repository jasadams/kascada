//! Borrowed request parsing and allocation-free exact-size response encoding.
use super::{APIS, Metadata};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Truncated,
    Invalid,
    Unsupported,
}
#[derive(Clone, Copy)]
pub(crate) struct Request<'a> {
    pub key: i16,
    pub version: i16,
    pub correlation: i32,
    topics: Option<&'a [u8]>,
    topic_count: usize,
    cluster_ops: bool,
    topic_ops: bool,
}
pub(super) struct Reader<'a> {
    pub(super) input: &'a [u8],
    pub(super) at: usize,
}
impl<'a> Reader<'a> {
    pub(super) fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        let end = self.at.checked_add(n).ok_or(Error::Invalid)?;
        let bytes = self.input.get(self.at..end).ok_or(Error::Truncated)?;
        self.at = end;
        Ok(bytes)
    }
    pub(super) fn i16(&mut self) -> Result<i16, Error> {
        Ok(i16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    pub(super) fn i32(&mut self) -> Result<i32, Error> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn bool(&mut self) -> Result<bool, Error> {
        match self.take(1)?[0] {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Invalid),
        }
    }
    pub(super) fn string(&mut self, nullable: bool) -> Result<Option<&'a str>, Error> {
        let n = self.i16()?;
        if n == -1 && nullable {
            return Ok(None);
        }
        let n = usize::try_from(n).map_err(|_| Error::Invalid)?;
        Ok(Some(
            std::str::from_utf8(self.take(n)?).map_err(|_| Error::Invalid)?,
        ))
    }
    pub(super) fn varint(&mut self) -> Result<u32, Error> {
        let mut n = 0u32;
        for index in 0..5 {
            let b = self.take(1)?[0];
            if index == 4 && b > 15 {
                return Err(Error::Invalid);
            }
            n |= u32::from(b & 127) << (index * 7);
            if b & 128 == 0 {
                if index > 0 && b == 0 {
                    return Err(Error::Invalid);
                }
                return Ok(n);
            }
        }
        Err(Error::Invalid)
    }
    pub(super) fn compact_string(&mut self) -> Result<&'a str, Error> {
        let n = self.varint()?.checked_sub(1).ok_or(Error::Invalid)? as usize;
        std::str::from_utf8(self.take(n)?).map_err(|_| Error::Invalid)
    }
    pub(super) fn tags(&mut self) -> Result<(), Error> {
        let n = self.varint()? as usize;
        if n > self.input.len().saturating_sub(self.at) / 2 {
            return Err(Error::Invalid);
        }
        let mut previous = None;
        for _ in 0..n {
            let tag = self.varint()?;
            if previous.is_some_and(|old| old >= tag) {
                return Err(Error::Invalid);
            }
            previous = Some(tag);
            let size = self.varint()? as usize;
            self.take(size)?;
        }
        Ok(())
    }
}
pub(crate) fn decode(input: &[u8], max_topics: usize) -> Result<Request<'_>, Error> {
    let mut r = Reader { input, at: 0 };
    let key = r.i16()?;
    let version = r.i16()?;
    let correlation = r.i32()?;
    if version < 0 {
        return Err(Error::Invalid);
    }
    // Unknown ApiVersions versions use its mandated v0 negotiation error. We
    // need only the stable fixed header; no unknown-version body is interpreted.
    if key == 18 && version > 3 {
        return Ok(Request {
            key,
            version,
            correlation,
            topics: None,
            topic_count: 0,
            cluster_ops: false,
            topic_ops: false,
        });
    }
    if !APIS
        .iter()
        .any(|&(k, min, max)| k == key && (min..=max).contains(&version))
    {
        return Err(Error::Unsupported);
    }
    if key == 0 {
        return Err(Error::Unsupported);
    }
    r.string(true)?;
    let mut request = Request {
        key,
        version,
        correlation,
        topics: None,
        topic_count: 0,
        cluster_ops: false,
        topic_ops: false,
    };
    if key == 18 {
        if version == 3 {
            r.tags()?;
            if r.compact_string()?.is_empty() || r.compact_string()?.is_empty() {
                return Err(Error::Invalid);
            }
            r.tags()?;
        }
    } else if key == 3 {
        let flexible = version == 9;
        let count = if flexible {
            r.tags()?; // RequestHeader2; client_id remains an ordinary nullable string.
            r.varint()?.checked_sub(1).map(|n| n as usize)
        } else {
            match r.i32()? {
                -1 => None,
                n if n >= 0 => Some(n as usize),
                _ => return Err(Error::Invalid),
            }
        };
        if let Some(count) = count {
            if count > max_topics || count > input.len().saturating_sub(r.at) / 2 {
                return Err(Error::Invalid);
            }
            let start = r.at;
            for _ in 0..count {
                if flexible {
                    r.compact_string()?;
                    r.tags()?;
                } else {
                    r.string(false)?;
                }
            }
            request.topics = Some(&input[start..r.at]);
            request.topic_count = count;
        }
        r.bool()?; // Auto-creation remains disabled broker policy.
        request.cluster_ops = r.bool()?;
        request.topic_ops = r.bool()?;
        if flexible {
            r.tags()?;
        }
    }
    if r.at != input.len() {
        return Err(Error::Invalid);
    }
    Ok(request)
}
impl<'a> Request<'a> {
    pub fn names(self) -> impl Iterator<Item = &'a str> {
        let mut r = Reader {
            input: self.topics.unwrap_or(&[]),
            at: 0,
        };
        (0..self.topic_count).map(move |_| {
            if self.version == 9 {
                let name = r.compact_string().expect("validated compact topic");
                r.tags().expect("validated topic tags");
                name
            } else {
                r.string(false).expect("validated topic").unwrap()
            }
        })
    }
    pub fn all_topics(self) -> bool {
        self.topics.is_none()
    }
}
pub(super) struct Writer<'a> {
    pub(super) output: Option<&'a mut [u8]>,
    pub(super) at: usize,
}
impl Writer<'_> {
    pub(super) fn bytes(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let end = self.at.checked_add(bytes.len()).ok_or(Error::Invalid)?;
        if let Some(output) = self.output.as_mut() {
            output
                .get_mut(self.at..end)
                .ok_or(Error::Truncated)?
                .copy_from_slice(bytes);
        }
        self.at = end;
        Ok(())
    }
    pub(super) fn i16(&mut self, n: i16) -> Result<(), Error> {
        self.bytes(&n.to_be_bytes())
    }
    pub(super) fn i32(&mut self, n: i32) -> Result<(), Error> {
        self.bytes(&n.to_be_bytes())
    }
    pub(super) fn string(&mut self, s: &str) -> Result<(), Error> {
        self.i16(i16::try_from(s.len()).map_err(|_| Error::Invalid)?)?;
        self.bytes(s.as_bytes())
    }
    pub(super) fn array(&mut self, count: usize, flexible: bool) -> Result<(), Error> {
        if flexible {
            self.varint(
                u32::try_from(count)
                    .map_err(|_| Error::Invalid)?
                    .checked_add(1)
                    .ok_or(Error::Invalid)?,
            )
        } else {
            self.i32(i32::try_from(count).map_err(|_| Error::Invalid)?)
        }
    }
    pub(super) fn text(&mut self, text: &str, flexible: bool) -> Result<(), Error> {
        if flexible {
            self.array(text.len(), true)?;
            self.bytes(text.as_bytes())
        } else {
            self.string(text)
        }
    }
    pub(super) fn varint(&mut self, mut n: u32) -> Result<(), Error> {
        loop {
            let b = (n & 127) as u8;
            n >>= 7;
            self.bytes(&[b | if n == 0 { 0 } else { 128 }])?;
            if n == 0 {
                return Ok(());
            }
        }
    }
}
pub(crate) fn encode(
    request: Request<'_>,
    metadata: Option<&Metadata<'_>>,
    output: Option<&mut [u8]>,
) -> Result<usize, Error> {
    let mut w = Writer { output, at: 0 };
    w.i32(0)?;
    w.i32(request.correlation)?;
    if request.key == 18 {
        let unsupported = request.version > 3;
        let version = if unsupported { 0 } else { request.version };
        w.i16(if unsupported { 35 } else { 0 })?;
        let apis = if unsupported { &[(18, 0, 3)][..] } else { APIS };
        if version == 3 {
            w.varint(apis.len() as u32 + 1)?;
        } else {
            w.i32(apis.len() as i32)?;
        }
        for &(key, min, max) in apis {
            w.i16(key)?;
            w.i16(min)?;
            w.i16(max)?;
            if version == 3 {
                w.varint(0)?;
            }
        }
        if version >= 1 {
            w.i32(0)?;
        }
        if version == 3 {
            w.varint(0)?;
        }
    } else {
        let flexible = request.version == 9;
        let m = metadata.ok_or(Error::Invalid)?;
        if flexible {
            w.varint(0)?; // ResponseHeader1.
        }
        w.i32(0)?;
        w.array(1, flexible)?;
        w.i32(m.discovery.broker)?;
        w.text(&m.listener.advertised_host, flexible)?;
        w.i32(i32::from(m.listener.advertised_port))?;
        if flexible {
            w.varint(0)?; // Null rack.
            w.varint(0)?; // Broker tags.
        } else {
            w.i16(-1)?;
        }
        w.text(&m.discovery.cluster, flexible)?;
        w.i32(m.discovery.broker)?;
        let count = if request.all_topics() {
            m.discovery.topics.len()
        } else {
            request.topic_count
        };
        w.array(count, flexible)?;
        let names: &mut dyn Iterator<Item = &str> = if request.all_topics() {
            &mut m.discovery.topics.iter().map(|t| t.name.as_str())
        } else {
            &mut request.names()
        };
        for name in names {
            let topic = m.discovery.topics.iter().find(|t| t.name == name);
            let valid = !name.is_empty()
                && name.len() <= 249
                && name != "."
                && name != ".."
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
            w.i16(if !valid {
                17
            } else if topic.is_none() {
                3
            } else {
                0
            })?;
            w.text(name, flexible)?;
            w.bytes(&[u8::from(topic.is_some_and(|t| t.internal))])?;
            w.array(topic.map_or(0, |t| t.routes.len()), flexible)?;
            if let Some(t) = topic {
                for (index, route) in t.routes.iter().enumerate() {
                    let available = m.availability.is_none_or(|bits| {
                        bits.get(t.route_start + index).copied().unwrap_or(false)
                    });
                    w.i16(if available { 0 } else { 5 })?;
                    w.i32(route.partition.index())?;
                    w.i32(if available { m.discovery.broker } else { -1 })?;
                    w.i32(route.epoch.get())?;
                    w.array(1, flexible)?;
                    w.i32(m.discovery.broker)?;
                    w.array(usize::from(available), flexible)?;
                    if available {
                        w.i32(m.discovery.broker)?;
                    }
                    w.array(usize::from(!available), flexible)?;
                    if !available {
                        w.i32(m.discovery.broker)?;
                    }
                    if flexible {
                        w.varint(0)?; // Partition tags.
                    }
                }
            }
            // ACL-free listener: all Kafka-supported topic resource operations.
            w.i32(if request.topic_ops && topic.is_some() {
                0x0df8
            } else {
                i32::MIN
            })?;
            if flexible {
                w.varint(0)?; // Topic tags.
            }
        }
        w.i32(if request.cluster_ops {
            0x1fa0
        } else {
            i32::MIN
        })?;
        if flexible {
            w.varint(0)?; // Response body tags.
        }
    }
    let length = i32::try_from(w.at - 4).map_err(|_| Error::Invalid)?;
    if let Some(output) = w.output {
        output[..4].copy_from_slice(&length.to_be_bytes());
    }
    Ok(w.at)
}
