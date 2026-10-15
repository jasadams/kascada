//! InitProducerId3 durable nontransactional allocation; partition owners enforce Produce retries.
use super::codec::{Error, Reader, Writer};
pub(crate) struct InitProducerId {
    pub correlation: i32,
    pub error: i16,
}
impl InitProducerId {
    pub fn decode(input: &[u8]) -> Result<Self, Error> {
        let mut r = Reader { input, at: 0 };
        if r.i16()? != 22 || r.i16()? != 3 {
            return Err(Error::Unsupported);
        }
        let correlation = r.i32()?;
        r.string(true)?;
        // Unknown tagged fields carry unsupported options, not ignorable promises.
        let header_tags = r.varint()?;
        if header_tags != 0 {
            return Err(Error::Unsupported);
        }
        let n = r.varint()?;
        let transactional = if n == 0 {
            false
        } else {
            std::str::from_utf8(r.take((n - 1) as usize)?).map_err(|_| Error::Invalid)?;
            true
        };
        let timeout = r.i32()?;
        let pid = i64::from_be_bytes(r.take(8)?.try_into().unwrap());
        let epoch = r.i16()?;
        if r.varint()? != 0 {
            return Err(Error::Unsupported);
        }
        if r.at != input.len() {
            return Err(Error::Invalid);
        }
        let error = if transactional {
            42
        } else if timeout <= 0 {
            50
        } else if !((pid == -1 && epoch == -1) || (pid >= 0 && epoch >= 0)) {
            42
        } else {
            0
        };
        Ok(Self { correlation, error })
    }
    pub fn encode(
        &self,
        allocated: Result<i64, i16>,
        output: Option<&mut [u8]>,
    ) -> Result<usize, Error> {
        let (error, pid, epoch) = match allocated {
            Ok(pid) => (0, pid, 0),
            Err(error) => (error, -1, -1),
        };
        let mut w = Writer { output, at: 0 };
        w.i32(22)?;
        w.i32(self.correlation)?;
        w.bytes(&[0])?;
        w.i32(0)?;
        w.i16(error)?;
        w.bytes(&pid.to_be_bytes())?;
        w.i16(epoch)?;
        w.bytes(&[0])?;
        Ok(w.at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn input() -> Vec<u8> {
        let mut b = vec![0, 22, 0, 3, 0, 0, 0, 1, 255, 255, 0, 0];
        b.extend(60000i32.to_be_bytes());
        b.extend((-1i64).to_be_bytes());
        b.extend((-1i16).to_be_bytes());
        b.push(0);
        b
    }
    #[test]
    fn bounded_flexible_framing_and_truthful_fields() {
        let b = input();
        for version in [-1i16, 0, 1, 2, 4] {
            let mut bad = b.clone();
            bad[2..4].copy_from_slice(&version.to_be_bytes());
            assert!(matches!(
                InitProducerId::decode(&bad),
                Err(Error::Unsupported)
            ));
        }
        assert_eq!(InitProducerId::decode(&b).unwrap().error, 0);
        for n in 0..b.len() {
            assert!(InitProducerId::decode(&b[..n]).is_err(), "prefix {n}");
        }
        let mut bad = b.clone();
        bad.push(0);
        assert!(InitProducerId::decode(&bad).is_err());
        let mut bad = b.clone();
        bad[10] = 1;
        assert!(matches!(
            InitProducerId::decode(&bad),
            Err(Error::Unsupported)
        ));
        let mut bad = b.clone();
        *bad.last_mut().unwrap() = 1;
        assert!(matches!(
            InitProducerId::decode(&bad),
            Err(Error::Unsupported)
        ));
        let mut bad = b.clone();
        bad[12..16].copy_from_slice(&0i32.to_be_bytes());
        assert_eq!(InitProducerId::decode(&bad).unwrap().error, 50);
        let mut bad = b.clone();
        bad[16..24].copy_from_slice(&8i64.to_be_bytes());
        assert_eq!(InitProducerId::decode(&bad).unwrap().error, 42);
        bad[24..26].copy_from_slice(&32767i16.to_be_bytes());
        assert_eq!(InitProducerId::decode(&bad).unwrap().error, 0);
        let r = InitProducerId::decode(&b).unwrap();
        let mut out = [0u8; 26];
        assert_eq!(r.encode(Ok(91), Some(&mut out)).unwrap(), 26);
        assert_eq!(&out[..4], &22i32.to_be_bytes());
        assert_eq!(&out[15..23], &91i64.to_be_bytes());
        assert_eq!(&out[23..25], &0i16.to_be_bytes());
        r.encode(Err(56), Some(&mut out)).unwrap();
        assert_eq!(&out[13..15], &56i16.to_be_bytes());
        assert_eq!(&out[15..23], &(-1i64).to_be_bytes());
        assert_eq!(&out[23..25], &(-1i16).to_be_bytes());
    }
}
