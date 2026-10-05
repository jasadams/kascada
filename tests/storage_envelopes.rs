use kascada::codec::{CodecError, FieldIter, FieldWriter, envelope::*};

#[path = "support/storage_fixtures.rs"]
mod storage_fixtures;
use storage_fixtures::literal as fixture;
#[test]
fn independent_literal_headers_commands_and_seal() {
    let bytes = fixture("segment-header");
    let header = SegmentHeader::decode(&bytes).unwrap();
    assert_eq!(header.generation, 1);
    assert_eq!(header.leader_epoch, 7);
    let mut out = [0; SEGMENT_LEN];
    header.encode(&mut out).unwrap();
    assert_eq!(out.as_slice(), bytes);
    for name in ["epoch-start", "producer-activity", "producer-expire"] {
        let bytes = fixture(name);
        let command = PartitionCommand::decode(&bytes).unwrap();
        let mut out = [0; 48];
        let len = command.encode(&mut out).unwrap();
        assert_eq!(&out[..len], bytes);
    }
    let bytes = fixture("commit-seal");
    let seal = CommitSeal::decode(&bytes).unwrap();
    assert_eq!(
        (seal.group_sequence, seal.previous_seal_end, seal.seal_end),
        (1, 160, 320)
    );
    let mut out = [0; SEAL_LEN];
    seal.encode(&mut out).unwrap();
    assert_eq!(out.as_slice(), bytes);
    let bytes = fixture("snapshot-header");
    let header = SnapshotHeader::decode(&bytes, 32 * 1024 * 1024).unwrap();
    let mut out = [0; SNAPSHOT_LEN];
    header.encode(&mut out, 32 * 1024 * 1024).unwrap();
    assert_eq!(out.as_slice(), bytes);
}
#[test]
fn independent_frame_crc_and_whole_checkpoint_hash() {
    for name in ["epoch-frame", "seal-frame"] {
        let bytes = fixture(name);
        let header = FrameHeader::decode(&bytes[..32], 1024 * 1024).unwrap();
        let mut crc = FrameChecksum::new(bytes[..32].try_into().unwrap(), 1024 * 1024).unwrap();
        while !crc.step(&bytes[32..], 3).unwrap() {}
        assert_eq!(crc.finish().unwrap(), header.checksum);
    }
    let bytes = fixture("empty-checkpoint");
    let mut digest = PayloadDigest::new(bytes.len());
    while !digest.step(&bytes, 7).unwrap() {}
    let result = digest.finish().unwrap();
    // Literal computed by the independent Python hashlib oracle.
    assert_eq!(
        result.sha256,
        [
            0x0a, 0x04, 0x26, 0x5c, 0xa4, 0x49, 0xfc, 0xe3, 0x6d, 0x18, 0x01, 0x09, 0xf2, 0x4c,
            0x69, 0xfd, 0x84, 0x02, 0x63, 0x43, 0xe4, 0x32, 0xca, 0x25, 0x25, 0x9e, 0xd5, 0x8b,
            0x23, 0x9d, 0xd3, 0xc2
        ]
    );
    let mut abc = PayloadDigest::new(3);
    assert!(abc.step(b"abc", 64 * 1024).unwrap());
    assert_eq!(
        abc.finish().unwrap().sha256,
        [
            0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
            0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
            0xf2, 0x00, 0x15, 0xad
        ]
    );
}
#[test]
fn checksum_valid_corruption_and_every_truncation_fail_closed() {
    let original = fixture("segment-header");
    for n in 0..original.len() {
        assert!(SegmentHeader::decode(&original[..n]).is_err());
    }
    for position in [8, 10, 12, 16, 80, 84, 88, 96, 104, 112, 120, 155] {
        let mut bytes = original.clone();
        match position {
            16 => bytes[16..32].fill(0),
            80 | 84 => bytes[position..position + 4].copy_from_slice(&(-1i32).to_le_bytes()),
            88 => bytes[88..96].fill(0),
            _ => bytes[position] = 0xff,
        }
        let crc = crc32c::crc32c(&bytes[..156]);
        bytes[156..].copy_from_slice(&crc.to_le_bytes());
        assert!(
            SegmentHeader::decode(&bytes).is_err(),
            "CRC-valid malformed header at {position}"
        );
    }
    let mut bytes = fixture("producer-activity");
    bytes[14] = 1;
    assert_eq!(PartitionCommand::decode(&bytes), Err(CodecError::Reserved));
    let mut bytes = fixture("epoch-frame");
    bytes[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
    assert_eq!(
        FrameHeader::decode(&bytes[..32], 1024 * 1024),
        Err(CodecError::Length)
    );
}
#[test]
fn crc_valid_foreign_identity_cannot_bind_to_authoritative_root() {
    let mut bytes = fixture("segment-header");
    let expected = SegmentHeader::decode(&bytes).unwrap().identity;
    for start in [16, 32, 48, 64] {
        let original = bytes[start];
        bytes[start] ^= 4;
        let crc = crc32c::crc32c(&bytes[..156]);
        bytes[156..].copy_from_slice(&crc.to_le_bytes());
        assert!(SegmentHeader::decode(&bytes).is_ok());
        assert_eq!(
            SegmentHeader::decode_for(&bytes, expected),
            Err(CodecError::Identity)
        );
        bytes[start] = original;
    }
    let bytes = fixture("snapshot-header");
    assert!(
        SnapshotHeader::decode_for(&bytes, 32 * 1024 * 1024, expected, SnapshotKind::Checkpoint)
            .is_ok()
    );
    assert_eq!(
        SnapshotHeader::decode_for(&bytes, 32 * 1024 * 1024, expected, SnapshotKind::State),
        Err(CodecError::Identity)
    );
}
#[test]
fn field_order_flags_and_lengths_are_checked_without_allocation() {
    let mut bytes = [0; 64];
    let mut w = FieldWriter::new(&mut bytes);
    w.field(1, true, &7u64.to_le_bytes()).unwrap();
    w.field(9, false, b"extension").unwrap();
    assert_eq!(w.field(9, false, b""), Err(CodecError::Order));
    let n = w.finish().unwrap();
    let fields = FieldIter::new(&bytes[..n])
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!((fields[0].id, fields[0].required), (1, true));
    assert!(!fields[1].required);
    let mut bad = bytes;
    bad[2] = 2;
    assert!(FieldIter::new(&bad[..n]).next().unwrap().is_err());
    let mut bad = bytes;
    bad[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(
        FieldIter::new(&bad[..n]).next().unwrap().unwrap_err(),
        CodecError::Truncated
    );
}
#[test]
fn work_quantum_and_incomplete_digests_are_explicit() {
    let bytes = vec![1; WORK_BYTES / 2 + 1];
    let mut digest = PayloadDigest::new(bytes.len());
    assert!(!digest.step(&bytes, usize::MAX).unwrap());
    assert!(digest.finish().is_err());
    let mut digest = PayloadDigest::new(1);
    assert_eq!(digest.step(&[1], 0), Err(CodecError::Pressure));
}
#[test]
fn internal_native_size_matches_independent_java_boundaries() {
    // Kafka3.4 MemoryRecords actual encoded sizes, java-size-oracle.json.
    for (key, value, total) in [
        (0, 0, 68),
        (1, 63, 133),
        (63, 64, 197),
        (64, 63, 197),
        (64, 64, 199),
        (1, 8191, 8263),
        (1, 8192, 8265),
        (8191, 1, 8263),
        (8192, 1, 8265),
        (4, 1048500, 1048576),
        (4, 1048501, 1048577),
        (4, 1048502, 1048578),
        (4, 1048503, 1048579),
        (4, 1048504, 1048580),
    ] {
        assert_eq!(
            kascada::codec::internal_batch_size(key, value).unwrap(),
            total
        );
    }
    assert!(kascada::codec::internal_batch_size(usize::MAX, 0).is_err());
    assert!(kascada::codec::internal_batch_size(0, usize::MAX).is_err());
}
