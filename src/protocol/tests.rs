use super::{codec::*, *};
fn header(key: i16, version: i16) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend(key.to_be_bytes());
    b.extend(version.to_be_bytes());
    b.extend(123i32.to_be_bytes());
    b.extend((-1i16).to_be_bytes());
    b
}
#[test]
fn api_versions3_literal_header0_and_flexible_body() {
    let mut b = header(18, 3);
    b.extend([0, 2, b'x', 2, b'1', 0]);
    let r = decode(&b, 10).unwrap();
    let n = encode(r, None, None).unwrap();
    let mut out = vec![0; n];
    encode(r, None, Some(&mut out)).unwrap();
    // Primary schema oracle, including exact assigned-offset activation ranges.
    assert_eq!(&out[..11], &[0, 0, 0, 82, 0, 0, 0, 123, 0, 0, 11]);
    assert_eq!(
        &out[11..],
        &[
            0, 3, 0, 8, 0, 9, 0, 0, 18, 0, 0, 0, 3, 0, 0, 0, 0, 7, 0, 7, 0, 0, 22, 0, 3, 0, 3, 0,
            0, 2, 0, 4, 0, 4, 0, 0, 23, 0, 3, 0, 3, 0, 0, 1, 0, 11, 0, 11, 0, 0, 10, 0, 2, 0, 3, 0,
            0, 8, 0, 8, 0, 8, 0, 0, 9, 0, 7, 0, 7, 0, 0, 0, 0, 0, 0
        ]
    );
}
#[test]
fn api_versions_legacy_and_unknown_version_negotiation() {
    for version in 0..3 {
        let bytes = header(18, version);
        let r = decode(&bytes, 10).unwrap();
        let n = encode(r, None, None).unwrap();
        assert_eq!(n, if version == 0 { 74 } else { 78 });
        let mut actual = vec![0; n];
        encode(r, None, Some(&mut actual)).unwrap();
        // Legacy schema: frame/correlation/error/int32 count, ten six-byte
        // tuples, and throttle only in v1/2. There are no flexible tags.
        let mut expected = Vec::new();
        expected.extend((if version == 0 { 70i32 } else { 74i32 }).to_be_bytes());
        expected.extend(123i32.to_be_bytes());
        expected.extend(0i16.to_be_bytes());
        expected.extend(10i32.to_be_bytes());
        for (key, minimum, maximum) in [
            (3i16, 8i16, 9i16),
            (18, 0, 3),
            (0, 7, 7),
            (22, 3, 3),
            (2, 4, 4),
            (23, 3, 3),
            (1, 11, 11),
            (10, 2, 3),
            (8, 8, 8),
            (9, 7, 7),
        ] {
            expected.extend(key.to_be_bytes());
            expected.extend(minimum.to_be_bytes());
            expected.extend(maximum.to_be_bytes());
        }
        if version > 0 {
            expected.extend(0i32.to_be_bytes());
        }
        assert_eq!(actual, expected);
    }
    let bytes = header(18, 99);
    let r = decode(&bytes, 10).unwrap();
    let mut out = vec![0; encode(r, None, None).unwrap()];
    encode(r, None, Some(&mut out)).unwrap();
    assert_eq!(&out[8..], &[0, 35, 0, 0, 0, 1, 0, 18, 0, 0, 0, 3]);
    assert_eq!(decode(&header(0, 7), 10).err(), Some(Error::Unsupported));
    assert_eq!(decode(&header(3, 7), 10).err(), Some(Error::Unsupported));
}
#[test]
fn tags_are_bounded_ordered_and_exact() {
    let mut b = header(18, 3);
    b.extend([1, 4, 2, 9, 8, 2, b'x', 2, b'1', 1, 6, 1, 7]);
    assert!(decode(&b, 10).is_ok());
    for end in 0..b.len() {
        assert!(decode(&b[..end], 10).is_err(), "prefix {end}");
    }
    b.push(0);
    assert_eq!(decode(&b, 10).err(), Some(Error::Invalid));
    let mut b = header(18, 3);
    b.extend([2, 2, 0, 1, 0, 2, b'x', 2, b'1', 0]);
    assert_eq!(decode(&b, 10).err(), Some(Error::Invalid));
    let mut b = header(18, 3);
    b.extend([128, 128, 128, 128, 16]);
    assert_eq!(decode(&b, 10).err(), Some(Error::Invalid));
}
#[test]
fn metadata_null_empty_counts_and_booleans() {
    let mut b = header(3, 8);
    b.extend((-1i32).to_be_bytes());
    b.extend([1, 0, 0]);
    assert!(decode(&b, 10).unwrap().all_topics());
    let mut b = header(3, 8);
    b.extend(0i32.to_be_bytes());
    b.extend([0, 0, 0]);
    assert!(!decode(&b, 10).unwrap().all_topics());
    assert_eq!(decode(&b, 10).unwrap().names().count(), 0);
    b[10..14].copy_from_slice(&i32::MAX.to_be_bytes());
    assert!(decode(&b, 10).is_err());
    b[10..14].copy_from_slice(&(-2i32).to_be_bytes());
    assert!(decode(&b, 10).is_err());
    b[10..14].copy_from_slice(&0i32.to_be_bytes());
    b[14] = 2;
    assert!(decode(&b, 10).is_err());
}
#[test]
fn registry_contains_only_activated_apis() {
    assert_eq!(
        APIS,
        &[
            (3, 8, 9),
            (18, 0, 3),
            (0, 7, 7),
            (22, 3, 3),
            (2, 4, 4),
            (23, 3, 3),
            (1, 11, 11),
            (10, 2, 3),
            (8, 8, 8),
            (9, 7, 7)
        ]
    );
}

#[test]
fn metadata9_compact_topics_tags_and_every_truncation() {
    let mut bytes = header(3, 9);
    // Header unknown tag, topic count1, compact name, topic tag, flags and body tag.
    bytes.extend([
        1, 5, 2, 9, 8, 2, 4, b'f', b'o', b'o', 1, 7, 1, 6, 1, 1, 1, 1, 9, 1, 8,
    ]);
    assert_eq!(
        decode(&bytes, 1).unwrap().names().collect::<Vec<_>>(),
        ["foo"]
    );
    assert!(decode(&bytes, 0).is_err());
    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end], 1).is_err(), "prefix{end}");
    }
    bytes.push(0);
    assert!(decode(&bytes, 1).is_err());
    for count in [0u8, 1] {
        let mut bytes = header(3, 9);
        bytes.extend([0, count, 0, 0, 0, 0]);
        let request = decode(&bytes, 0).unwrap();
        assert_eq!(request.all_topics(), count == 0);
        assert_eq!(request.names().count(), 0);
    }
    for tail in [
        vec![0, 2, 0, 0, 0, 0, 0],
        vec![0, 128, 128, 128, 128, 16],
        vec![2, 1, 0, 1, 0, 1, 0, 0, 0, 0],
        vec![0, 1, 2, 0, 0, 0],
    ] {
        let mut bytes = header(3, 9);
        bytes.extend(tail);
        assert!(decode(&bytes, 10).is_err());
    }
    assert_eq!(decode(&header(3, 10), 10).err(), Some(Error::Unsupported));
}
