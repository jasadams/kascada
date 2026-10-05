//! Literal fixtures are authored by the independent Python oracle, not Rust
//! roundtrips. These codecs do not activate a writer/recovery or Kafka handler.
use kascada::codec::{
    CodecError, FieldWriter,
    coordinator::{CommandRef, CommandValidator, KeyRef, SnapshotRef},
    state::{Limits, RecordKind, RecordRef, VALIDATION_QUANTUM, ValidationScratch},
};

#[path = "support/storage_fixtures.rs"]
mod storage_fixtures;
use storage_fixtures::literal;

fn validate(kind: RecordKind, bytes: &[u8], nested: bool) -> Result<usize, CodecError> {
    let record = if nested {
        RecordRef::nested(kind, bytes)?
    } else {
        RecordRef::payload(kind, bytes)
    };
    let mut workspace = vec![0xff; ValidationScratch::bytes_for(bytes.len())?];
    let mut validator = record.validator(Limits::default(), &mut workspace)?;
    let mut steps = 0;
    loop {
        let p = validator.step(7, VALIDATION_QUANTUM)?;
        assert!(p.bytes <= VALIDATION_QUANTUM && p.items <= 7);
        steps += 1;
        if p.done {
            break;
        }
    }
    let token = validator.finish()?;
    let mut copy = vec![0; bytes.len()];
    let mut cursor = token.encode_cursor();
    while !cursor.step(&mut copy, 13)?.done {}
    assert_eq!(copy, bytes);
    Ok(steps)
}
#[test]
fn independently_authored_inventory_and_all_five_modular_retry_ranges() {
    validate(
        RecordKind::PartitionState,
        &literal("fresh-partition-state-payload"),
        false,
    )
    .unwrap();
    let checkpoint = literal("populated-checkpoint-payload");
    validate(RecordKind::Checkpoint, &checkpoint, false).unwrap();
    // The first retained range crosses signed sequence max: MAX-1,MAX,0.
    let field = RecordRef::payload(RecordKind::Checkpoint, &checkpoint)
        .field(5, Limits::default())
        .unwrap();
    let kascada::codec::state::ValueRef::Array(producers) = field else {
        panic!()
    };
    let kascada::codec::state::ArrayItem::Producer(producer) =
        producers.iter().next().unwrap().unwrap()
    else {
        panic!()
    };
    assert_eq!(producer.retry_count, 5);
    assert_eq!(producer.next_sequence, 5);
    let oldest = producer.retries().next().unwrap().unwrap();
    assert_eq!(
        (
            oldest.first_sequence,
            oldest.last_sequence,
            oldest.base,
            oldest.last
        ),
        (i32::MAX - 1, 0, 0, 2)
    );
}
#[test]
fn all_command_types_and_full_snapshot_match_independent_golden_shapes() {
    for name in [
        "issued",
        "completed",
        "terminal",
        "offset-commit",
        "offset-expiry",
        "topic-fence",
        "issued-again",
        "old-admitted-commit",
        "offset-recreate",
        "deleted",
        "standalone-vector",
        "standalone-deleted",
    ] {
        let value = literal(&format!("coordinator-{name}"));
        let key = literal(&format!("coordinator-{name}-key"));
        let mut scratch = vec![0xff; ValidationScratch::bytes_for(value.len()).unwrap()];
        let command = CommandRef::new(&value, 1_048_576).unwrap();
        let key = KeyRef::decode(&key, Limits::default()).unwrap();
        let expected = command.entry_count;
        let mut validator =
            CommandValidator::new(command, key, Limits::default(), &mut scratch).unwrap();
        let mut ticks = 0;
        loop {
            let p = validator
                .step(5, VALIDATION_QUANTUM)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            assert!(p.bytes <= VALIDATION_QUANTUM);
            ticks += 1;
            if p.done {
                break;
            }
        }
        assert!(
            ticks > expected as usize,
            "cannot declare done at first child"
        );
        validator.finish().unwrap();
    }
    for name in [
        "coordinator-after-issued",
        "coordinator-after-completed",
        "coordinator-final-snapshot",
        "coordinator-after-standalone-deleted",
    ] {
        let bytes = literal(name);
        let mut scratch = vec![0xff; ValidationScratch::bytes_for(bytes.len()).unwrap()];
        let mut validator = SnapshotRef::new(&bytes, Limits::default())
            .unwrap()
            .validator(Limits::default(), &mut scratch)
            .unwrap();
        loop {
            let p = validator
                .step(5, VALIDATION_QUANTUM)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            assert!(p.bytes <= VALIDATION_QUANTUM);
            if p.done {
                break;
            }
        }
        validator.finish_document().unwrap();
    }
}
fn field_payload(fields: &[(u16, &[u8])]) -> Vec<u8> {
    let size = fields.iter().map(|(_, v)| 8 + v.len()).sum();
    let mut bytes = vec![0; size];
    let mut w = FieldWriter::new(&mut bytes);
    for (id, value) in fields {
        w.field(*id, true, value).unwrap();
    }
    w.finish().unwrap();
    bytes
}
#[test]
fn required_version_order_unknown_and_no_admission_workspace_errors() {
    let good = literal("fresh-partition-state-payload");
    let record = RecordRef::payload(RecordKind::PartitionState, &good);
    assert!(matches!(
        record.validator(Limits::default(), &mut []),
        Err(CodecError::Pressure)
    ));
    let missing = field_payload(&[(1, &1u64.to_le_bytes())]);
    assert_eq!(
        validate(RecordKind::PartitionState, &missing, false),
        Err(CodecError::MissingField)
    );
    let mut unknown = good.clone();
    unknown.extend_from_slice(&[99, 0, 1, 0, 0, 0, 0, 0]);
    assert_eq!(
        validate(RecordKind::PartitionState, &unknown, false),
        Err(CodecError::UnknownRequired)
    );
    let mut zero = good;
    zero[8..16].fill(0);
    assert_eq!(
        validate(RecordKind::PartitionState, &zero, false),
        Err(CodecError::Semantics)
    );
    assert!(matches!(
        RecordRef::nested(RecordKind::GroupState, &[2, 0, 0, 0]),
        Err(CodecError::Version)
    ));
}
#[test]
fn optional_unknown_field_is_one_cursor_item_and_bounded_validation() {
    let mut bytes = literal("fresh-partition-state-payload");
    for id in 9u16..4096 {
        bytes.extend_from_slice(&id.to_le_bytes());
        bytes.extend_from_slice(&[0; 6]);
    }
    let record = RecordRef::payload(RecordKind::PartitionState, &bytes);
    let mut iter = record.fields();
    for _ in 0..8 {
        assert!(iter.next().unwrap().unwrap().spec.is_some());
    }
    assert!(iter.next().unwrap().unwrap().spec.is_none());
    assert!(validate(RecordKind::PartitionState, &bytes, false).unwrap() > 400);
}

fn field_range(bytes: &[u8], id: u16, nested: bool) -> std::ops::Range<usize> {
    let mut at = if nested { 4 } else { 0 };
    while at < bytes.len() {
        let field = u16::from_le_bytes(bytes[at..at + 2].try_into().unwrap());
        let len = u32::from_le_bytes(bytes[at + 4..at + 8].try_into().unwrap()) as usize;
        if field == id {
            return at + 8..at + 8 + len;
        }
        at += 8 + len;
    }
    panic!("missing fixture field")
}
#[test]
fn checkpoint_frontier_clock_and_epoch_constraints_reject_validly_framed_bad_state() {
    for (id, replacement) in [(2, 6i64), (7, 999i64)] {
        let mut bytes = literal("populated-checkpoint-payload");
        let range = field_range(&bytes, id, false);
        bytes[range].copy_from_slice(&replacement.to_le_bytes());
        assert_eq!(
            validate(RecordKind::Checkpoint, &bytes, false),
            Err(CodecError::Semantics)
        );
    }
    let mut bytes = literal("populated-checkpoint-payload");
    let epochs = field_range(&bytes, 4, false);
    let second_start = epochs.start + 4 + 12 + 4;
    bytes[second_start..second_start + 8].copy_from_slice(&8i64.to_le_bytes());
    assert_eq!(
        validate(RecordKind::Checkpoint, &bytes, false),
        Err(CodecError::Semantics)
    );
    let checkpoint = literal("projected-empty-epochs-checkpoint");
    validate(RecordKind::Checkpoint, &checkpoint[112..], false).unwrap();
}
#[test]
fn protocol_preferences_are_linear_bounded_and_not_limited_by_member_count() {
    let bytes = literal("member-65-protocols");
    validate(RecordKind::Member, &bytes, true).unwrap();
    let mut bad = bytes.clone();
    let protocols = field_range(&bad, 5, true);
    let first = protocols.start + 8;
    let len = u32::from_le_bytes(
        bad[protocols.start + 4..protocols.start + 8]
            .try_into()
            .unwrap(),
    ) as usize;
    let second = first + len + 4;
    let first_ordinal = field_range(&bad[first..first + len], 3, true);
    let next_len = u32::from_le_bytes(bad[second - 4..second].try_into().unwrap()) as usize;
    let second_ordinal = field_range(&bad[second..second + next_len], 3, true);
    let ordinal = bad[first + first_ordinal.start..first + first_ordinal.end].to_vec();
    bad[second + second_ordinal.start..second + second_ordinal.end].copy_from_slice(&ordinal);
    assert_eq!(
        validate(RecordKind::Member, &bad, true),
        Err(CodecError::Order)
    );
}
#[test]
fn command_validator_cannot_stop_after_first_valid_vector_entry() {
    let mut value = literal("coordinator-standalone-vector");
    let key = literal("coordinator-standalone-vector-key");
    let first_len = u32::from_le_bytes(value[32..36].try_into().unwrap()) as usize;
    let second_start = 36 + first_len + 4;
    let second_len =
        u32::from_le_bytes(value[second_start - 4..second_start].try_into().unwrap()) as usize;
    let topic = field_range(&value[second_start..second_start + second_len], 2, true);
    value[second_start + topic.start..second_start + topic.end].fill(0);
    let mut scratch = vec![0; ValidationScratch::bytes_for(value.len()).unwrap()];
    let mut v = CommandValidator::new(
        CommandRef::new(&value, 1_048_576).unwrap(),
        KeyRef::decode(&key, Limits::default()).unwrap(),
        Limits::default(),
        &mut scratch,
    )
    .unwrap();
    loop {
        match v.step(1, VALIDATION_QUANTUM) {
            Err(e) => {
                assert_eq!(e, CodecError::Identity);
                break;
            }
            Ok(p) => assert!(!p.done, "first child cannot end the vector"),
        }
    }
}

fn validate_snapshot(bytes: &[u8]) -> Result<(), CodecError> {
    let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len())?];
    let mut validator =
        SnapshotRef::new(bytes, Limits::default())?.validator(Limits::default(), &mut scratch)?;
    while !validator.step(3, VALIDATION_QUANTUM)?.done {}
    validator.finish_document()
}
fn snapshot_record_range(bytes: &[u8], wanted: RecordKind) -> std::ops::Range<usize> {
    let mut pos = 16;
    for entry in SnapshotRef::new(bytes, Limits::default())
        .unwrap()
        .entries(Limits::default())
    {
        let entry = entry.unwrap();
        let key_len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4 + key_len;
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if entry.value.kind() == wanted {
            return pos..pos + len;
        }
        pos += len;
    }
    panic!("missing fixture record")
}
#[test]
fn static_group_generation_and_snapshot_receipt_frontiers_are_closed() {
    let original = literal("coordinator-after-completed");
    let record = snapshot_record_range(&original, RecordKind::GroupState);
    let mut group = original[record].to_vec();
    let generation = field_range(&group, 1, true);
    group[generation].copy_from_slice(&(-1i32).to_le_bytes());
    assert_eq!(
        validate(RecordKind::GroupState, &group, true),
        Err(CodecError::Semantics)
    );
    let mut snapshot = literal("coordinator-final-snapshot");
    let record = snapshot_record_range(&snapshot, RecordKind::TopicFence);
    let field = field_range(&snapshot[record.clone()], 9, true);
    let frontier = i64::from_le_bytes(snapshot[4..12].try_into().unwrap());
    snapshot[record.start + field.start..record.start + field.end]
        .copy_from_slice(&(frontier + 1).to_le_bytes());
    assert_eq!(validate_snapshot(&snapshot), Err(CodecError::Semantics));
    let mut checkpoint = literal("internal-checkpoint")[112..].to_vec();
    let c = field_range(&checkpoint, 2, false);
    checkpoint[c].copy_from_slice(&10i64.to_le_bytes());
    assert_eq!(
        validate(RecordKind::Checkpoint, &checkpoint, false),
        Err(CodecError::Semantics)
    );
}
#[test]
fn checkpoint_generation_cannot_alias_segment_and_epoch_projection_keeps_l_anchor() {
    let mut state = literal("fresh-partition-state-payload");
    let inventory = field_range(&state, 4, false);
    let segment_generation = state[inventory.start + 4..inventory.start + 12].to_vec();
    let checkpoint = field_range(&state, 5, false);
    state[checkpoint.start..checkpoint.start + 8].copy_from_slice(&segment_generation);
    assert_eq!(
        validate(RecordKind::PartitionState, &state, false),
        Err(CodecError::Semantics)
    );
    let mut checkpoint = literal("projected-empty-epochs-checkpoint")[112..].to_vec();
    let epoch = field_range(&checkpoint, 4, false);
    checkpoint[epoch.start + 8..epoch.start + 16].copy_from_slice(&1i64.to_le_bytes());
    assert_eq!(
        validate(RecordKind::Checkpoint, &checkpoint, false),
        Err(CodecError::Semantics)
    );
}

#[test]
fn two_maximum_identifier_fields_cannot_overrun_one_validation_quantum() {
    let mut member = literal("member-65-protocols");
    for (id, len, nullable) in [(1, 32747usize, false), (2, 32767usize, true)] {
        let range = field_range(&member, id, true);
        let mut value = Vec::new();
        if nullable {
            value.push(1);
        }
        value.extend_from_slice(&(len as u32).to_le_bytes());
        value.resize(value.len() + len, b'x');
        member[range.start - 4..range.start].copy_from_slice(&(value.len() as u32).to_le_bytes());
        member.splice(range, value);
    }
    // Static membership is unsupported, but the complete structural scan of
    // both maximum identifiers still has to respect every work quantum.
    assert_eq!(
        validate(RecordKind::Member, &member, true),
        Err(CodecError::Semantics)
    );
}

#[test]
fn callers_cannot_expand_identifier_limits_beyond_bounded_profile() {
    let bytes = literal("fresh-partition-state-payload");
    let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len()).unwrap()];
    let limits = Limits {
        string_bytes: 32768,
        ..Limits::default()
    };
    assert!(matches!(
        RecordRef::payload(RecordKind::PartitionState, &bytes).validator(limits, &mut scratch),
        Err(CodecError::Length)
    ));
}

#[test]
fn manually_modified_views_cannot_bypass_admission_framing() {
    let value = literal("coordinator-issued");
    let mut command = CommandRef::new(&value, 1_048_576).unwrap();
    let group = vec![b'g'; 32768];
    let mut scratch = vec![0; ValidationScratch::bytes_for(value.len()).unwrap()];
    assert!(matches!(
        CommandValidator::new(
            command,
            KeyRef::GroupGeneration(&group),
            Limits::default(),
            &mut scratch
        ),
        Err(CodecError::Length)
    ));
    command.entry_count = 0;
    assert!(matches!(
        CommandValidator::new(
            command,
            KeyRef::GroupGeneration(b"g"),
            Limits::default(),
            &mut scratch
        ),
        Err(CodecError::Length)
    ));
    let bytes = literal("coordinator-after-issued");
    let mut snapshot = SnapshotRef::new(&bytes, Limits::default()).unwrap();
    let mut small_scratch = vec![0; ValidationScratch::bytes_for(bytes.len()).unwrap()];
    assert!(matches!(
        snapshot.validator(
            Limits {
                bytes: bytes.len() - 1,
                ..Limits::default()
            },
            &mut small_scratch
        ),
        Err(CodecError::Length)
    ));
    snapshot.command_offset = -2;
    let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len()).unwrap()];
    assert!(matches!(
        snapshot.validator(Limits::default(), &mut scratch),
        Err(CodecError::Length)
    ));
}
