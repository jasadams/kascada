//! Independent client batches anchor codec-only evidence, not broker compatibility.
use kascada::codec::native::{
    NativeCompression, NativeError, NativeHeaderMutation, NativeLimits, NativeMode, NativeSummary,
    NativeValidator, increment_sequence,
};
const NONE: &[u8] = include_bytes!("../tools/codec-fixtures/vectors/java-none.batch");
const LZ4: &[u8] = include_bytes!("../tools/codec-fixtures/vectors/java-lz4.batch");
const C_NONE: &[u8] = include_bytes!("../tools/codec-fixtures/vectors/librdkafka-none.batch");
const C_LZ4: &[u8] = include_bytes!("../tools/codec-fixtures/vectors/librdkafka-lz4.batch");
fn limits() -> NativeLimits {
    NativeLimits {
        native_bytes: 1048576,
        expanded_bytes: 16777216,
        records: 65536,
    }
}
// Separate bitwise polynomial oracle; production uses pinned crc32c library.
fn crc(bytes: &[u8]) -> u32 {
    let mut c = !0u32;
    for b in bytes {
        c ^= *b as u32;
        for _ in 0..8 {
            c = (c >> 1) ^ ((0u32.wrapping_sub(c & 1)) & 0x82f63b78);
        }
    }
    !c
}
fn seal(b: &mut [u8]) {
    let c = crc(&b[21..]);
    b[17..21].copy_from_slice(&c.to_be_bytes());
}
fn validate(b: &[u8], mode: NativeMode, quantum: usize) -> Result<NativeSummary, NativeError> {
    let mut state = NativeValidator::new(b, limits(), mode)?;
    let mut work = vec![0; state.workspace_len()];
    for _ in 0..2000000 {
        let s = state.step(b, &mut work, quantum, 1)?;
        assert!(s.bytes <= quantum);
        assert!(s.records <= 1);
        if let Some(summary) = s.summary {
            return Ok(summary);
        }
    }
    panic!("bounded fixture progress");
}
fn mutate(
    b: &[u8],
    summary: &NativeSummary,
    offset: i64,
    epoch: i32,
    quantum: usize,
) -> Result<Vec<u8>, NativeError> {
    let mut mutation = NativeHeaderMutation::new(b, summary, offset, epoch)?;
    for _ in 0..100000 {
        let s = mutation.step(b, quantum)?;
        assert!(s.bytes <= quantum);
        if let Some(header) = s.header {
            let mut result = b.to_vec();
            result[..61].copy_from_slice(&header);
            return Ok(result);
        }
    }
    panic!("header plan progress");
}
fn artifact(name: &str, bytes: &[u8]) {
    if let Some(directory) = std::env::var_os("KASCADA_NATIVE_MUTATIONS_DIR") {
        let directory = std::path::PathBuf::from(directory);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(directory.join(name), bytes).unwrap();
    }
}

#[test]
fn real_java_none_lz4_match_fixed_summary_at_small_and_large_quantums() {
    for bytes in [NONE, LZ4] {
        for quantum in [64, 127, 65536] {
            let s = validate(bytes, NativeMode::Producer, quantum).unwrap();
            assert_eq!(s.records(), 3);
            assert_eq!(s.last_offset_delta(), 2);
            assert_eq!(s.base_timestamp(), 1000);
            assert_eq!(s.max_timestamp(), 1010);
            assert_eq!(s.header_max_timestamp(), 1010);
            assert_eq!(
                (
                    s.producer_id(),
                    s.producer_epoch(),
                    s.base_sequence(),
                    s.last_sequence()
                ),
                (42, 2, i32::MAX - 1, 0)
            );
            assert_eq!(s.crc32c(), crc(&bytes[21..]));
            assert_eq!(s.expanded_bytes(), NONE.len() - 61);
        }
    }
    assert_eq!(
        validate(LZ4, NativeMode::Producer, 64)
            .unwrap()
            .compression(),
        NativeCompression::Lz4
    );
    assert_eq!(increment_sequence(i32::MAX, 1).unwrap(), 0);
    assert_eq!(increment_sequence(i32::MAX - 1, 3).unwrap(), 1);
}
#[test]
fn mutation_preserves_payload_and_reconciles_max_with_crc_then_stored_validation() {
    for source in [NONE, LZ4] {
        let mut wrong = source.to_vec();
        wrong[35..43].copy_from_slice(&999i64.to_be_bytes());
        seal(&mut wrong);
        let s = validate(&wrong, NativeMode::Producer, 64).unwrap();
        assert_eq!(s.max_timestamp(), 1010);
        // Even CRC-valid stored headers cannot retain the incorrect maximum.
        let mut stored_wrong = wrong.clone();
        stored_wrong[12..16].copy_from_slice(&3i32.to_be_bytes());
        assert_eq!(
            validate(&stored_wrong, NativeMode::Stored, 64),
            Err(NativeError::Timestamp)
        );
        let fixed = mutate(&wrong, &s, 100, 3, 64).unwrap();
        artifact(
            if source == NONE {
                "java-none.reconciled.batch"
            } else {
                "java-lz4.reconciled.batch"
            },
            &fixed,
        );
        assert_eq!(&fixed[61..], &wrong[61..]);
        assert_eq!(&fixed[43..61], &wrong[43..61]);
        assert_eq!(i64::from_be_bytes(fixed[..8].try_into().unwrap()), 100);
        assert_eq!(i32::from_be_bytes(fixed[12..16].try_into().unwrap()), 3);
        assert_eq!(
            u32::from_be_bytes(fixed[17..21].try_into().unwrap()),
            crc(&fixed[21..])
        );
        assert_eq!(
            validate(&fixed, NativeMode::Stored, 65536)
                .unwrap()
                .max_timestamp(),
            1010
        );
        assert_eq!(
            validate(&fixed, NativeMode::Producer, 64),
            Err(NativeError::Framing)
        );
        let canonical = validate(source, NativeMode::Producer, 64).unwrap();
        let assigned = mutate(source, &canonical, 100, 3, 64).unwrap();
        assert_eq!(&assigned[17..], &source[17..]); // Only offset and leader epoch changed.
    }
}
#[test]
fn crc_valid_malformed_inner_records_counts_varints_and_offsets_are_rejected() {
    let mut vectors = Vec::new();
    let mut b = NONE.to_vec();
    b[64] = 2;
    vectors.push(b); // First relative offset becomes1.
    let mut b = NONE.to_vec();
    b[61] = 0;
    vectors.push(b); // Zero-length first record.
    let mut b = NONE.to_vec();
    b[57..61].copy_from_slice(&2i32.to_be_bytes());
    b[23..27].copy_from_slice(&1i32.to_be_bytes());
    vectors.push(b);
    let mut b = NONE.to_vec();
    b[61..66].fill(255);
    vectors.push(b); // Overflowing varint.
    let mut b = NONE.to_vec();
    b[27..35].copy_from_slice(&i64::MAX.to_be_bytes());
    vectors.push(b); // Later timestamp+10 overflow.
    let mut b = NONE.to_vec();
    b.push(0);
    let len = (b.len() - 12) as i32;
    b[8..12].copy_from_slice(&len.to_be_bytes());
    vectors.push(b);
    for mut b in vectors {
        seal(&mut b);
        assert!(validate(&b, NativeMode::Producer, 64).is_err());
    }
}
#[test]
fn framing_flags_identity_limits_crc_and_workspace_fail_before_success() {
    for n in 0..61 {
        assert!(NativeValidator::new(&NONE[..n], limits(), NativeMode::Producer).is_err());
    }
    for flags in [1u16, 2, 4, 8, 16, 32, 64, 128, 32768] {
        let mut b = NONE.to_vec();
        b[21..23].copy_from_slice(&flags.to_be_bytes());
        seal(&mut b);
        assert_eq!(
            validate(&b, NativeMode::Producer, 64),
            Err(NativeError::Attributes)
        );
    }
    let mut b = NONE.to_vec();
    b[16] = 1;
    assert_eq!(
        validate(&b, NativeMode::Producer, 64),
        Err(NativeError::Magic)
    );
    let mut b = NONE.to_vec();
    b[0..8].copy_from_slice(&1i64.to_be_bytes());
    assert_eq!(
        validate(&b, NativeMode::Producer, 64),
        Err(NativeError::Framing)
    );
    let mut b = NONE.to_vec();
    b[43..51].copy_from_slice(&(-1i64).to_be_bytes());
    seal(&mut b);
    assert_eq!(
        validate(&b, NativeMode::Producer, 64),
        Err(NativeError::Producer)
    );
    let mut b = NONE.to_vec();
    *b.last_mut().unwrap() ^= 1;
    assert_eq!(
        validate(&b, NativeMode::Producer, 64),
        Err(NativeError::Crc)
    );
    let mut state = NativeValidator::new(LZ4, limits(), NativeMode::Producer).unwrap();
    assert_eq!(
        state.step(LZ4, &mut [], 64, 1).unwrap_err(),
        NativeError::Workspace
    );
    assert_eq!(
        state.step(LZ4, &mut [], 0, 1).unwrap_err(),
        NativeError::InvalidBudget
    );
    let mut tight = limits();
    tight.expanded_bytes = 128;
    let mut state = NativeValidator::new(LZ4, tight, NativeMode::Producer).unwrap();
    let mut work = vec![0; 128];
    let mut rejected = false;
    for _ in 0..10000 {
        match state.step(LZ4, &mut work, 64, 1) {
            Err(NativeError::Limit) => {
                rejected = true;
                break;
            }
            Err(e) => panic!("{e:?}"),
            Ok(s) => assert!(s.summary.is_none()),
        }
    }
    assert!(rejected);
    let s = validate(NONE, NativeMode::Producer, 64).unwrap();
    assert!(NativeHeaderMutation::new(NONE, &s, i64::MAX - 2, 0).is_err());
    let mut changed = NONE.to_vec();
    changed[70] ^= 1;
    let mut plan = NativeHeaderMutation::new(&changed, &s, 0, 0).unwrap();
    let mut rejected = false;
    for _ in 0..10000 {
        match plan.step(&changed, 64) {
            Err(NativeError::Crc) => {
                rejected = true;
                break;
            }
            Err(e) => panic!("{e:?}"),
            Ok(s) => assert!(s.header.is_none()),
        }
    }
    assert!(rejected);
}
#[test]
fn lz4_frame_damage_and_valid_crc_expansion_attacks_are_rejected() {
    for index in [61, 65, 66, 67, 68, 72, 95, 133, 144] {
        let mut b = LZ4.to_vec();
        b[index] ^= 255;
        seal(&mut b);
        assert!(
            validate(&b, NativeMode::Producer, 64).is_err(),
            "mutation{index}"
        );
    }
    for len in 61..LZ4.len() {
        let mut b = LZ4[..len].to_vec();
        b[8..12].copy_from_slice(&((len - 12) as i32).to_be_bytes());
        seal(&mut b);
        assert!(validate(&b, NativeMode::Producer, 64).is_err());
    }
}

#[test]
fn real_librdkafka_none_lz4_and_java_decode_artifacts_are_native() {
    for (name, source) in [
        ("java-none", NONE),
        ("java-lz4", LZ4),
        ("librdkafka-none", C_NONE),
        ("librdkafka-lz4", C_LZ4),
    ] {
        for quantum in [64, 127, 65536] {
            let summary = validate(source, NativeMode::Producer, quantum).unwrap();
            assert_eq!(summary.stored_position(), None);
            assert_eq!(summary.records(), 3);
            assert_eq!(summary.max_timestamp(), 1010);
            if name.starts_with("librdkafka") {
                assert_eq!(
                    (
                        summary.producer_id(),
                        summary.producer_epoch(),
                        summary.base_sequence(),
                        summary.last_sequence()
                    ),
                    (-1, -1, -1, -1)
                );
            }
        }
        let summary = validate(source, NativeMode::Producer, 64).unwrap();
        let assigned = mutate(source, &summary, 100, 3, 64).unwrap();
        assert_eq!(&assigned[61..], &source[61..]);
        let stored = validate(&assigned, NativeMode::Stored, 64).unwrap();
        assert_eq!(stored.stored_position(), Some((100, 3)));
        artifact(&format!("{name}.assigned.batch"), &assigned);
    }
}

#[test]
fn incremental_lz4_decoding_matches_independent_library_for_both_clients() {
    use std::io::Read;
    for (compressed, plain) in [(LZ4, NONE), (C_LZ4, C_NONE)] {
        let mut reference = Vec::new();
        lz4_flex::frame::FrameDecoder::new(&compressed[61..])
            .read_to_end(&mut reference)
            .unwrap();
        assert_eq!(reference, &plain[61..]);
        for quantum in [64, 65, 127, 65536] {
            let mut state =
                NativeValidator::new(compressed, limits(), NativeMode::Producer).unwrap();
            let mut workspace = vec![0; state.workspace_len()];
            for _ in 0..2000000 {
                let step = state.step(compressed, &mut workspace, quantum, 1).unwrap();
                assert!(step.bytes <= quantum);
                if let Some(summary) = step.summary {
                    assert_eq!(&workspace[..summary.expanded_bytes()], reference);
                    break;
                }
            }
        }
    }
}

#[test]
fn malformed_lz4_last_literals_are_not_accepted_even_when_permissive_decoder_can_expand() {
    use std::io::Read;
    // Keep exactly the same expanded record bytes, but illegally replace four of
    // the last five literals with the previous overlapping match (offset1).
    let mut bad = LZ4.to_vec();
    assert_eq!(bad[134], 239);
    assert_eq!(bad[135], 0x50);
    bad[134] += 4;
    bad[135] = 0x10;
    bad.drain(137..141);
    bad[68..72].copy_from_slice(&65u32.to_le_bytes());
    let length = (bad.len() - 12) as i32;
    bad[8..12].copy_from_slice(&length.to_be_bytes());
    seal(&mut bad);
    let mut permissive = Vec::new();
    lz4_flex::frame::FrameDecoder::new(&bad[61..])
        .read_to_end(&mut permissive)
        .unwrap();
    assert_eq!(permissive, &NONE[61..]);
    assert_eq!(
        validate(&bad, NativeMode::Producer, 64),
        Err(NativeError::Lz4)
    );
    artifact("java-lz4.bad-last-literals.batch", &bad);
}

#[test]
fn pinned_record_reader_semantics_do_not_invent_utf8_or_timestamp_filters() {
    // Kafka's DefaultRecord treats negative key/value/header-value lengths as
    // null, reads (rather than filters) record attributes, and decodes header
    // UTF-8 with replacement. The codec preserves these original opaque bytes.
    let payload = [18u8, 127, 0, 0, 3, 5, 2, 2, 255, 3];
    let mut b = NONE[..61].to_vec();
    b.extend_from_slice(&payload);
    let length = (b.len() - 12) as i32;
    b[8..12].copy_from_slice(&length.to_be_bytes());
    b[23..27].copy_from_slice(&0i32.to_be_bytes());
    b[57..61].copy_from_slice(&1i32.to_be_bytes());
    b[27..35].copy_from_slice(&(-5i64).to_be_bytes());
    b[35..43].copy_from_slice(&(-5i64).to_be_bytes());
    b[43..51].copy_from_slice(&(-1i64).to_be_bytes());
    b[51..53].copy_from_slice(&(-1i16).to_be_bytes());
    b[53..57].copy_from_slice(&(-1i32).to_be_bytes());
    seal(&mut b);
    let summary = validate(&b, NativeMode::Producer, 64).unwrap();
    assert_eq!(summary.max_timestamp(), -5);
    assert_eq!(&mutate(&b, &summary, 0, 0, 64).unwrap()[61..], payload);
}

#[test]
fn adversarial_crc_valid_mutations_have_bounded_progress_and_no_parser_panics() {
    // Deterministic corruption across all native bytes, including fields excluded
    // from batchCRC. Recompute CRC to exercise structural rather than checksum gates.
    for source in [NONE, LZ4, C_NONE, C_LZ4] {
        for index in 0..source.len() {
            let mut b = source.to_vec();
            b[index] ^= 0xa5;
            seal(&mut b);
            let Ok(mut state) = NativeValidator::new(
                &b,
                NativeLimits {
                    expanded_bytes: 4096,
                    ..limits()
                },
                NativeMode::Producer,
            ) else {
                continue;
            };
            let mut workspace = vec![0; state.workspace_len()];
            let mut terminal = false;
            for _ in 0..20000 {
                match state.step(&b, &mut workspace, 64, 1) {
                    Err(_) => {
                        terminal = true;
                        break;
                    }
                    Ok(s) => {
                        assert!(s.bytes <= 64);
                        if s.summary.is_some() {
                            terminal = true;
                            break;
                        }
                    }
                }
            }
            assert!(terminal, "mutation{index} must finish or reject boundedly");
        }
    }
}

#[test]
fn real_java_boundary_batches_enforce_native_expanded_and_record_caps() {
    const NATIVE: &[u8] =
        include_bytes!("../tools/codec-fixtures/vectors/boundaries/native-limit.batch");
    const NATIVE_OVER: &[u8] =
        include_bytes!("../tools/codec-fixtures/vectors/boundaries/native-over-limit.batch");
    const EXPANDED: &[u8] =
        include_bytes!("../tools/codec-fixtures/vectors/boundaries/expanded-limit.batch");
    const EXPANDED_OVER: &[u8] =
        include_bytes!("../tools/codec-fixtures/vectors/boundaries/expanded-over-limit.batch");
    const RECORDS: &[u8] =
        include_bytes!("../tools/codec-fixtures/vectors/boundaries/records-limit.batch");
    const RECORDS_OVER: &[u8] =
        include_bytes!("../tools/codec-fixtures/vectors/boundaries/records-over-limit.batch");
    assert_eq!(NATIVE.len(), 1048576);
    assert_eq!(NATIVE_OVER.len(), 1048577);
    assert_eq!(
        validate(NATIVE, NativeMode::Producer, 65536)
            .unwrap()
            .records(),
        1
    );
    assert_eq!(
        validate(NATIVE_OVER, NativeMode::Producer, 65536),
        Err(NativeError::Limit)
    );
    assert_eq!(
        validate(EXPANDED, NativeMode::Producer, 65536)
            .unwrap()
            .expanded_bytes(),
        16777216
    );
    assert_eq!(
        validate(EXPANDED_OVER, NativeMode::Producer, 65536),
        Err(NativeError::Limit)
    );
    assert_eq!(
        validate(RECORDS, NativeMode::Producer, 65536)
            .unwrap()
            .records(),
        65536
    );
    assert_eq!(
        validate(RECORDS_OVER, NativeMode::Producer, 65536),
        Err(NativeError::Count)
    );
}

#[test]
fn lz4_independent_frame_variants_checksums_and_content_size_are_validated() {
    use lz4_flex::frame::{BlockSize, FrameEncoder, FrameInfo};
    use std::io::Write;
    for size in [
        BlockSize::Max64KB,
        BlockSize::Max256KB,
        BlockSize::Max1MB,
        BlockSize::Max4MB,
    ] {
        let info = FrameInfo::new()
            .block_size(size)
            .content_size(Some((NONE.len() - 61) as u64))
            .block_checksums(true)
            .content_checksum(true);
        let mut encoder = FrameEncoder::with_frame_info(info, Vec::new());
        encoder.write_all(&NONE[61..]).unwrap();
        let frame = encoder.finish().unwrap();
        let mut b = NONE[..61].to_vec();
        b[21..23].copy_from_slice(&3u16.to_be_bytes());
        b.extend_from_slice(&frame);
        let length = (b.len() - 12) as i32;
        b[8..12].copy_from_slice(&length.to_be_bytes());
        seal(&mut b);
        assert_eq!(
            validate(&b, NativeMode::Producer, 64)
                .unwrap()
                .expanded_bytes(),
            NONE.len() - 61
        );
        let mut bad = b.clone();
        *bad.last_mut().unwrap() ^= 1;
        seal(&mut bad);
        assert_eq!(
            validate(&bad, NativeMode::Producer, 64),
            Err(NativeError::Lz4Checksum)
        );
        let mut bad = b.clone();
        bad[67..75].copy_from_slice(&((NONE.len() - 62) as u64).to_le_bytes());
        bad[75] = ((xxhash_rust::xxh32::xxh32(&bad[65..75], 0) >> 8) & 255) as u8;
        seal(&mut bad);
        assert_eq!(
            validate(&bad, NativeMode::Producer, 64),
            Err(NativeError::Lz4)
        );
        let mut linked = b.clone();
        linked[65] &= !0x20;
        linked[75] = ((xxhash_rust::xxh32::xxh32(&linked[65..75], 0) >> 8) & 255) as u8;
        seal(&mut linked);
        assert_eq!(
            validate(&linked, NativeMode::Producer, 64),
            Err(NativeError::Lz4)
        );
    }
}

#[test]
fn timestamp_projection_matches_independent_unsorted_records_without_short_circuit() {
    // Kafka Java Decode.java oracle: offsets0/1/2 have timestamps1000/995/1010.
    for input in [NONE, LZ4] {
        for (target, expected) in [
            (994, Some((0, 1000))),
            (995, Some((0, 1000))),
            (1000, Some((0, 1000))),
            (1001, Some((2, 1010))),
            (1010, Some((2, 1010))),
            (1011, None),
        ] {
            let mut validator =
                NativeValidator::new(input, limits(), NativeMode::Producer).unwrap();
            validator.seek_timestamp(target);
            let mut work = vec![0; validator.workspace_len()];
            assert_eq!(validator.timestamp_match(), None);
            for step in 0..200000 {
                let result = validator.step(input, &mut work, 64, 1).unwrap();
                assert!(result.bytes <= 64 && result.records <= 1);
                if result.summary.is_some() {
                    assert_eq!(validator.timestamp_match(), expected);
                    break;
                }
                assert_eq!(validator.timestamp_match(), None);
                assert!(step < 199999);
            }
        }
        let mut bad = input.to_vec();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        let mut validator = NativeValidator::new(&bad, limits(), NativeMode::Producer).unwrap();
        validator.seek_timestamp(0);
        let mut work = vec![0; validator.workspace_len()];
        let error = loop {
            match validator.step(&bad, &mut work, 64, 1) {
                Ok(s) => assert!(s.summary.is_none()),
                Err(e) => break e,
            }
        };
        assert_eq!(error, NativeError::Crc);
        assert_eq!(validator.timestamp_match(), None);
    }
}
