use super::reducer::*;
use crate::codec::{
    coordinator::{CommandRef, CommandValidator, KeyRef},
    state::{Limits, ValidationScratch, ValueRef},
};
fn fixture(name: &str) -> Vec<u8> {
    let path = format!(
        "{}/tests/fixtures/storage-v1/{name}.hex",
        env!("CARGO_MANIFEST_DIR")
    );
    let hex = std::fs::read_to_string(path).unwrap();
    let hex: String = hex.split_whitespace().collect();
    hex.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|b| u8::from_str_radix(std::str::from_utf8(b).unwrap(), 16).unwrap())
        .collect()
}
fn command<'a>(bytes: &'a [u8], key: &'a [u8]) -> CommandRef<'a> {
    let limits = Limits::default();
    let command = CommandRef::new(bytes, limits.bytes).unwrap();
    let key = KeyRef::decode(key, limits).unwrap();
    let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len()).unwrap()];
    let mut validation = CommandValidator::new(command, key, limits, &mut scratch).unwrap();
    while !validation.step(256, 65536).unwrap().done {}
    validation.finish().unwrap();
    command
}
fn before<'a>(
    group: Option<Group<'a>>,
    offset: Option<crate::codec::state::RecordRef<'a>>,
    fence: Option<Fence>,
) -> Before<'a> {
    Before {
        group,
        offset,
        fence,
    }
}
#[test]
fn frozen_group_commands_preserve_issued_and_completed_floors() {
    let limits = Limits::default();
    let issued_bytes = fixture("coordinator-issued");
    let issued_key = fixture("coordinator-issued-key");
    let issued = command(&issued_bytes, &issued_key);
    let Effect::Group(group) = reduce(
        issued,
        issued.entries().next().unwrap().unwrap(),
        before(None, None, None),
        limits,
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(
        (
            group.generation.issued,
            group.generation.completed,
            group.generation.status,
            group.generation.timeout_ms
        ),
        (0, -1, 1, 30_000)
    );
    assert!(group.state.managed(limits).unwrap());
    assert_eq!(group.state.revision(limits).unwrap(), 1);
    assert!(
        reduce(
            issued,
            issued.entries().next().unwrap().unwrap(),
            before(Some(group), None, None),
            limits
        )
        .is_err()
    );
    let completed_bytes = fixture("coordinator-completed");
    let completed_key = fixture("coordinator-completed-key");
    let completed = command(&completed_bytes, &completed_key);
    let Effect::Group(stable) = reduce(
        completed,
        completed.entries().next().unwrap().unwrap(),
        before(Some(group), None, None),
        limits,
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(
        (
            stable.generation.issued,
            stable.generation.completed,
            stable.generation.status
        ),
        (0, 0, 2)
    );
    assert_eq!(stable.state.revision(limits).unwrap(), 2);
    assert_eq!(stable.state.members(limits).unwrap(), 1);
    let terminal_bytes = fixture("coordinator-terminal");
    let terminal_key = fixture("coordinator-terminal-key");
    let terminal = command(&terminal_bytes, &terminal_key);
    let Effect::Group(empty) = reduce(
        terminal,
        terminal.entries().next().unwrap().unwrap(),
        before(Some(stable), None, None),
        limits,
    )
    .unwrap() else {
        panic!()
    };
    assert_eq!(
        (
            empty.generation.issued,
            empty.generation.completed,
            empty.generation.status
        ),
        (0, 0, 1)
    );
    assert_eq!(empty.state.revision(limits).unwrap(), 3);
    assert_eq!(empty.state.members(limits).unwrap(), 0);
    assert_eq!(
        empty.state.protocol(limits).unwrap(),
        Some(b"consumer".as_slice())
    );
}
#[test]
fn frozen_offset_commit_expiry_recreation_checks_exact_versions_and_time() {
    let limits = Limits::default();
    let bytes = fixture("coordinator-standalone-vector");
    let key = fixture("coordinator-standalone-vector-key");
    let vector = command(&bytes, &key);
    let mut entries = vector.entries();
    let entry = entries.next().unwrap().unwrap();
    let Effect::Offset {
        initial: Some(group),
        value,
    } = reduce(vector, entry, before(None, None, None), limits).unwrap()
    else {
        panic!()
    };
    assert_eq!(
        (
            group.generation.issued,
            group.generation.completed,
            group.generation.timeout_ms
        ),
        (-1, -1, 0)
    );
    assert!(!group.state.managed(limits).unwrap());
    assert!(matches!(value.field(5, limits).unwrap(), ValueRef::U64(1)));
    assert!(
        reduce(
            vector,
            entry,
            before(Some(group), Some(value), None),
            limits
        )
        .is_err()
    );
    // Admission witness revision0 remains causal after a later issued generation.
    let issued_bytes = fixture("coordinator-issued");
    let issued_key = fixture("coordinator-issued-key");
    let issued = command(&issued_bytes, &issued_key);
    let Effect::Group(transition) = reduce(
        issued,
        issued.entries().next().unwrap().unwrap(),
        before(Some(group), None, None),
        limits,
    )
    .unwrap() else {
        panic!()
    };
    let delayed = entries.next().unwrap().unwrap();
    let Effect::Offset { initial, value: _ } = reduce(
        vector,
        delayed,
        before(Some(transition), None, None),
        limits,
    )
    .unwrap() else {
        panic!()
    };
    assert!(initial.is_none());
    assert!(!transition.state.managed(limits).unwrap());
    assert!(
        reduce(
            vector,
            entry,
            before(
                Some(group),
                None,
                Some(Fence {
                    operation: [1; 16],
                    broker_time: 0,
                    version: 1,
                    delete_revision: 1,
                    cleanup_complete: false
                })
            ),
            limits
        )
        .is_err()
    );
}
#[test]
fn frozen_topic_fence_refuses_reordered_and_regressing_cleanup() {
    let bytes = fixture("coordinator-topic-fence");
    let key = fixture("coordinator-topic-fence-key");
    let command = command(&bytes, &key);
    let entry = command.entries().next().unwrap().unwrap();
    let Effect::Fence(fence) =
        reduce(command, entry, before(None, None, None), Limits::default()).unwrap()
    else {
        panic!()
    };
    assert_eq!(fence.version, 1);
    assert!(fence.delete_revision > 0);
    assert!(
        reduce(
            command,
            entry,
            before(None, None, Some(fence)),
            Limits::default()
        )
        .is_err()
    );
}

#[test]
fn native_envelope_preserves_exact_frozen_command_and_rejects_extra_records() {
    use crate::codec::coordinator::{NativeCommandPlan, NativeCommandRef};
    use crate::codec::native::{NativeLimits, NativeMode, NativeValidator};
    let key = fixture("coordinator-standalone-vector-key");
    let value = fixture("coordinator-standalone-vector");
    let plan = NativeCommandPlan::new(key.len(), value.len(), 110, 1_048_576).unwrap();
    let mut native = vec![0; plan.encoded_len()];
    let mut cursor = 0;
    while !plan
        .copy_step(&key, &value, &mut native, &mut cursor)
        .unwrap()
    {}
    let crc = crc32c::crc32c(&native[21..]);
    native[17..21].copy_from_slice(&crc.to_be_bytes());
    let mut scratch = vec![0; 16 * 1024 * 1024];
    let mut validator = NativeValidator::new(
        &native,
        NativeLimits {
            native_bytes: 1_048_576,
            expanded_bytes: 16 * 1024 * 1024,
            records: 65536,
        },
        NativeMode::Producer,
    )
    .unwrap();
    let summary = loop {
        if let Some(summary) = validator
            .step(&native, &mut scratch, 65536, 256)
            .unwrap()
            .summary
        {
            break summary;
        }
    };
    assert_eq!(summary.records(), 1);
    assert_eq!(native, fixture("coordinator-native-envelope"));
    let decoded = NativeCommandRef::parse(&native).unwrap();
    assert_eq!(decoded.key, key);
    assert_eq!(decoded.value, value);
    native[57..61].copy_from_slice(&2i32.to_be_bytes());
    assert!(NativeCommandRef::parse(&native).is_err());
    assert!(NativeCommandPlan::new(32_767, 1_048_576, 110, 1_048_576).is_err());
}

/// This test-only map is not owner/storage authority. Frozen independent values
/// are the expected output; no production encoder constructs that expectation.
#[test]
fn all_six_commands_match_frozen_normalized_state_and_stale_expiry_refuses() {
    use crate::codec::coordinator::{CommandType, SnapshotRef};
    use crate::codec::state::RecordRef;
    use std::collections::BTreeMap;
    let names = [
        "issued",
        "completed",
        "offset-commit",
        "terminal",
        "old-admitted-commit",
        "offset-expiry",
        "offset-recreate",
        "issued-again",
        "deleted",
        "topic-fence",
        "standalone-vector",
    ];
    let fixtures: Vec<_> = names
        .iter()
        .map(|name| {
            (
                fixture(&format!("coordinator-{name}")),
                fixture(&format!("coordinator-{name}-key")),
            )
        })
        .collect();
    let mut groups = BTreeMap::<Vec<u8>, Group<'_>>::new();
    let mut offsets = BTreeMap::<(Vec<u8>, [u8; 16], i32), RecordRef<'_>>::new();
    let mut fences = BTreeMap::<[u8; 16], Fence>::new();
    let limits = Limits::default();
    for (bytes, key_bytes) in &fixtures {
        let command = command(bytes, key_bytes);
        let key = KeyRef::decode(key_bytes, limits).unwrap();
        let group_key = key.group().unwrap_or_default();
        let group = groups.get(group_key).copied();
        // Stage all effects against the existing committed group classification;
        // the implicit partner from entry1 is not a new eligibility witness.
        let mut effects = Vec::new();
        for entry in command.entries() {
            let entry = entry.unwrap();
            let (topic, partition) = if matches!(
                command.command_type,
                CommandType::OffsetCommitVector | CommandType::OffsetExpiryVector
            ) {
                let ValueRef::Uuid(topic) = entry.field(2, limits).unwrap() else {
                    panic!()
                };
                let ValueRef::I32(partition) = entry.field(3, limits).unwrap() else {
                    panic!()
                };
                (topic, partition)
            } else if let KeyRef::TopicFence(topic) = key {
                (topic, 0)
            } else {
                ([0; 16], 0)
            };
            let old = offsets
                .get(&(group_key.to_vec(), topic, partition))
                .copied();
            let effect = reduce(
                command,
                entry,
                before(group, old, fences.get(&topic).copied()),
                limits,
            )
            .unwrap();
            effects.push((topic, partition, effect));
        }
        for (topic, partition, effect) in effects {
            match effect {
                Effect::Group(after) => {
                    groups.insert(group_key.to_vec(), after);
                }
                Effect::Offset { initial, value } => {
                    if let Some(group) = initial {
                        groups.insert(group_key.to_vec(), group);
                    }
                    offsets.insert((group_key.to_vec(), topic, partition), value);
                }
                Effect::Fence(fence) => {
                    fences.insert(topic, fence);
                }
            }
        }
        if command.command_type == CommandType::OffsetCommitVector && bytes == &fixtures[6].0 {
            let stale = command_ref_for_test(&fixtures[5].0);
            let old = offsets.get(&(b"g".to_vec(), [2; 16], 0)).copied();
            assert!(
                reduce(
                    stale,
                    stale.entries().next().unwrap().unwrap(),
                    before(groups.get(b"g".as_slice()).copied(), old, None),
                    limits
                )
                .is_err()
            );
        }
    }
    assert_eq!((groups.len(), offsets.len(), fences.len()), (2, 3, 1));
    let final_bytes = fixture("coordinator-final-snapshot");
    let expected = SnapshotRef::new(&final_bytes, limits).unwrap();
    assert_eq!(expected.command_offset, 10);
    for entry in expected.entries(limits) {
        let entry = entry.unwrap();
        match entry.key {
            KeyRef::GroupGeneration(group) => {
                let actual = groups.get(group).unwrap().generation;
                assert!(
                    matches!(entry.value.field(1,limits).unwrap(),ValueRef::I32(n) if n==actual.issued)
                );
                assert!(
                    matches!(entry.value.field(2,limits).unwrap(),ValueRef::I32(n) if n==actual.completed)
                );
                assert!(
                    matches!(entry.value.field(3,limits).unwrap(),ValueRef::U8(n) if n==actual.status)
                );
                assert!(
                    matches!(entry.value.field(4,limits).unwrap(),ValueRef::I32(n) if n==actual.timeout_ms)
                );
                assert!(
                    matches!(entry.value.field(5,limits).unwrap(),ValueRef::Uuid(n) if n==actual.operation)
                );
                assert!(
                    matches!(entry.value.field(6,limits).unwrap(),ValueRef::I64(n) if n==actual.broker_time)
                );
            }
            KeyRef::GroupState(group) => {
                let actual = groups.get(group).unwrap().state;
                match actual {
                    GroupState::Record(record) => {
                        assert_eq!(field_bytes(record), field_bytes(entry.value))
                    }
                    GroupState::Initial {
                        managed,
                        operation,
                        broker_time,
                    } => {
                        assert!(matches!(
                            entry.value.field(1, limits).unwrap(),
                            ValueRef::I32(-1)
                        ));
                        assert!(matches!(
                            entry.value.field(2, limits).unwrap(),
                            ValueRef::U8(1)
                        ));
                        assert!(
                            matches!(entry.value.field(3,limits).unwrap(),ValueRef::Bool(v) if v==managed)
                        );
                        assert!(matches!(
                            entry.value.field(4, limits).unwrap(),
                            ValueRef::NullableString(None)
                        ));
                        assert!(matches!(
                            entry.value.field(5, limits).unwrap(),
                            ValueRef::NullableString(None)
                        ));
                        assert!(matches!(
                            entry.value.field(6, limits).unwrap(),
                            ValueRef::NullableString(None)
                        ));
                        assert!(
                            matches!(entry.value.field(7,limits).unwrap(),ValueRef::Array(v) if v.count==0)
                        );
                        assert!(
                            matches!(entry.value.field(8,limits).unwrap(),ValueRef::NullableI64(Some(v)) if v==broker_time)
                        );
                        assert!(matches!(
                            entry.value.field(9, limits).unwrap(),
                            ValueRef::U64(1)
                        ));
                        assert!(
                            matches!(entry.value.field(10,limits).unwrap(),ValueRef::Uuid(v) if v==operation)
                        );
                        assert!(
                            matches!(entry.value.field(11,limits).unwrap(),ValueRef::I64(v) if v==broker_time)
                        );
                    }
                }
            }
            KeyRef::Offset {
                group,
                topic,
                partition,
            } => assert_eq!(
                field_bytes(*offsets.get(&(group.to_vec(), topic, partition)).unwrap()),
                field_bytes(entry.value)
            ),
            KeyRef::TopicFence(topic) => {
                let actual = fences.get(&topic).unwrap();
                assert!(
                    matches!(entry.value.field(1, limits).unwrap(), ValueRef::Uuid(v) if v == actual.operation)
                );
                assert!(
                    matches!(entry.value.field(4, limits).unwrap(), ValueRef::I64(v) if v == actual.broker_time)
                );
                assert!(
                    matches!(entry.value.field(2,limits).unwrap(),ValueRef::U64(v) if v==actual.delete_revision)
                );
                assert!(
                    matches!(entry.value.field(3,limits).unwrap(),ValueRef::U64(v) if v==actual.version)
                );
                assert!(
                    matches!(entry.value.field(5,limits).unwrap(),ValueRef::Bool(v) if v==actual.cleanup_complete)
                );
            }
            KeyRef::TransactionState(_) => {
                panic!("group-only frozen history unexpectedly contains transactions")
            }
        }
    }
}
fn command_ref_for_test(bytes: &[u8]) -> CommandRef<'_> {
    CommandRef::new(bytes, 1_048_576).unwrap()
}
fn field_bytes(record: crate::codec::state::RecordRef<'_>) -> Vec<(u16, &[u8])> {
    record
        .fields()
        .map(|f| {
            let f = f.unwrap();
            (f.id, f.bytes)
        })
        .collect()
}

fn transaction_apply<'a>(
    bytes: &'a [u8],
    key: &'a [u8],
    old: Option<Transaction<'a>>,
) -> Result<Option<Transaction<'a>>, crate::codec::CodecError> {
    let limits = Limits::default();
    let command = CommandRef::new(bytes, limits.bytes)?;
    let decoded_key = KeyRef::decode(key, limits)?;
    let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len())?];
    let mut validator = CommandValidator::new(command, decoded_key, limits, &mut scratch)?;
    while !validator.step(256, 65536)?.done {}
    validator.finish()?;
    let entry = command.entries().next().unwrap()?;
    let after = transaction_transition(command, entry, old)?;
    if let Some(after) = after {
        let mut positions = [0; 3];
        for _ in 0..258 {
            if transaction_members_step(
                crate::coordinator::reducer::byte_field(entry, 2)?,
                old,
                after,
                &mut positions,
            )? {
                return Ok(Some(after));
            }
        }
        panic!("bounded two-way membership continuation did not finish");
    }
    Ok(None)
}

#[test]
fn transaction_frozen_commit_retirement_recreation_and_snapshot() {
    let key = fixture("transaction-key");
    let input = [
        "ready",
        "enroll",
        "decide",
        "progress",
        "complete",
        "retire",
        "ready-again",
    ]
    .map(|n| fixture(&format!("transaction-{n}")));
    let mut state = None;
    for (index, bytes) in input.iter().enumerate() {
        state = transaction_apply(bytes, &key, state).unwrap();
        if index == 4 {
            let state = state.unwrap();
            assert_eq!(
                (
                    state.pid().unwrap(),
                    state.epoch().unwrap(),
                    state.revision().unwrap(),
                    state.cycle().unwrap(),
                    state.status().unwrap()
                ),
                (41, 0, 5, 1, 5)
            );
            let raw = fixture("transaction-final-snapshot");
            let snapshot =
                crate::codec::coordinator::SnapshotRef::new(&raw, Limits::default()).unwrap();
            let mut scratch = vec![0; ValidationScratch::bytes_for(raw.len()).unwrap()];
            let mut validation = snapshot.validator(Limits::default(), &mut scratch).unwrap();
            while !validation.step(256, 65536).unwrap().done {}
            validation.finish_document().unwrap();
            let entry = snapshot.entries(Limits::default()).next().unwrap().unwrap();
            assert!(matches!(entry.key, KeyRef::TransactionState(b"shared")));
            assert_eq!(entry.value.field_bytes(), state.0.field_bytes());
        }
        if index == 5 {
            assert!(state.is_none());
        }
    }
    let recreated = state.unwrap();
    assert_eq!(
        (
            recreated.pid().unwrap(),
            recreated.revision().unwrap(),
            recreated.cycle().unwrap()
        ),
        (42, 1, 0)
    );
    assert!(transaction_apply(&input[5], &key, state).is_err());
    let transaction_key = KeyRef::decode(&key, Limits::default()).unwrap();
    assert_eq!(transaction_key.group(), None);
    assert_eq!(transaction_key.routing_id(), Some(b"shared".as_slice()));
    let mut group_key = key.clone();
    group_key[2..4].copy_from_slice(&2u16.to_le_bytes());
    assert_eq!(
        KeyRef::decode(&group_key, Limits::default())
            .unwrap()
            .group(),
        Some(b"shared".as_slice())
    );
}

#[test]
fn transaction_deadline_stale_identity_and_opposite_decision_refuse() {
    let key = fixture("transaction-key");
    let input = [
        "ready",
        "enroll",
        "late-commit",
        "stale-commit",
        "timeout",
        "decide",
    ]
    .map(|n| fixture(&format!("transaction-{n}")));
    let initialized = transaction_apply(&input[0], &key, None).unwrap();
    let ongoing = transaction_apply(&input[1], &key, initialized).unwrap();
    assert!(transaction_apply(&input[2], &key, ongoing).is_err());
    assert!(transaction_apply(&input[3], &key, ongoing).is_err());
    let abort = transaction_apply(&input[4], &key, ongoing).unwrap();
    assert_eq!(abort.unwrap().status().unwrap(), 4);
    assert!(transaction_apply(&input[5], &key, abort).is_err());
}

#[test]
fn transaction_sixteen_required_fields_and_unknown_required_fail_closed() {
    use crate::codec::{
        CodecError, FieldWriter,
        state::{RecordKind, RecordRef},
    };
    let raw = fixture("transaction-ready");
    let command = CommandRef::new(&raw, 1048576).unwrap();
    let entry = command.entries().next().unwrap().unwrap();
    let ValueRef::Record(state) = entry.field(7, Limits::default()).unwrap() else {
        panic!()
    };
    let validate = |raw: &[u8]| {
        let record = RecordRef::nested(RecordKind::TransactionState, raw)?;
        let mut scratch = vec![0; ValidationScratch::bytes_for(raw.len())?];
        let mut validator = record.validator(Limits::default(), &mut scratch)?;
        while !validator.step(256, 65536)?.done {}
        validator.finish().map(|_| ())
    };
    for missing in [0, 15, 16] {
        let mut bytes = vec![0; 2048];
        bytes[..4].copy_from_slice(&[1, 0, 0, 0]);
        let mut writer = FieldWriter::new(&mut bytes[4..]);
        for field in state.fields() {
            let field = field.unwrap();
            if field.id != missing {
                writer.field(field.id, true, field.bytes).unwrap();
            }
        }
        let end = writer.finish().unwrap() + 4;
        bytes.truncate(end);
        if missing == 0 {
            assert_eq!(validate(&bytes), Ok(()));
            let mut unknown = bytes.clone();
            unknown.extend_from_slice(&[17, 0, 1, 0, 0, 0, 0, 0]);
            assert_eq!(validate(&unknown), Err(CodecError::UnknownRequired));
            let mut duplicate = bytes.clone();
            duplicate.extend_from_slice(&[16, 0, 1, 0, 0, 0, 0, 0]);
            assert!(validate(&duplicate).is_err());
            bytes[0] = 2;
            assert_eq!(validate(&bytes), Err(CodecError::Version));
        } else {
            assert_eq!(validate(&bytes), Err(CodecError::MissingField));
        }
    }
}

/// Pure-slice caller contract: collect all candidate effects before exposing any.
/// This deliberately owns no broker state and proves no storage commitment.
#[test]
fn invalid_later_vector_entry_discards_all_candidate_effects() {
    let bytes = fixture("coordinator-standalone-vector");
    let key = fixture("coordinator-standalone-vector-key");
    let command = command(&bytes, &key);
    let limits = Limits::default();
    let first = command.entries().next().unwrap().unwrap();
    let Effect::Offset { value, .. } =
        reduce(command, first, before(None, None, None), limits).unwrap()
    else {
        panic!()
    };
    let mut visited = 0;
    let mut visible = Vec::new();
    let staged: Result<Vec<_>, _> = command
        .entries()
        .map(|entry| {
            visited += 1;
            // Entry one is eligible. Entry two expects missing version0 but its
            // independent journal-position witness already has version1.
            reduce(
                command,
                entry?,
                before(None, (visited == 2).then_some(value), None),
                limits,
            )
        })
        .collect();
    if let Ok(effects) = staged {
        visible = effects;
    }
    assert_eq!(visited, 2);
    assert!(visible.is_empty());
    let valid: Result<Vec<_>, _> = command
        .entries()
        .map(|entry| reduce(command, entry?, before(None, None, None), limits))
        .collect();
    assert_eq!(valid.unwrap().len(), 2);
}

#[test]
fn exhausted_versions_and_generation_floors_refuse_without_effects() {
    let bytes = fixture("coordinator-issued");
    let key = fixture("coordinator-issued-key");
    let command = command(&bytes, &key);
    let entry = command.entries().next().unwrap().unwrap();
    let before_group = Group {
        generation: Generation {
            issued: i32::MAX,
            completed: i32::MAX,
            status: 1,
            timeout_ms: 30000,
            operation: [1; 16],
            broker_time: 0,
        },
        state: GroupState::Initial {
            managed: true,
            operation: [1; 16],
            broker_time: 0,
        },
    };
    assert!(
        reduce(
            command,
            entry,
            before(Some(before_group), None, None),
            Limits::default()
        )
        .is_err()
    );
    let bytes = fixture("coordinator-topic-fence");
    let key = fixture("coordinator-topic-fence-key");
    let command = self::command(&bytes, &key);
    let entry = command.entries().next().unwrap().unwrap();
    for fence in [
        Fence {
            operation: [1; 16],
            broker_time: 0,
            version: u64::MAX,
            delete_revision: 1,
            cleanup_complete: false,
        },
        Fence {
            operation: [1; 16],
            broker_time: 0,
            version: 0,
            delete_revision: 999,
            cleanup_complete: false,
        },
        Fence {
            operation: [1; 16],
            broker_time: 0,
            version: 0,
            delete_revision: 42,
            cleanup_complete: true,
        },
    ] {
        assert!(
            reduce(
                command,
                entry,
                before(None, None, Some(fence)),
                Limits::default()
            )
            .is_err()
        );
    }
}

#[test]
fn envelope_copy_is_bounded_and_malformed_framing_refuses() {
    use crate::codec::coordinator::{NativeCommandPlan, NativeCommandRef};
    let key = vec![1; 32767];
    let value = vec![2; 200000];
    let plan = NativeCommandPlan::new(key.len(), value.len(), 110, 1_048_576).unwrap();
    let mut output = vec![0; plan.encoded_len()];
    let mut cursor = 0;
    loop {
        let previous = cursor;
        let done = plan
            .copy_step(&key, &value, &mut output, &mut cursor)
            .unwrap();
        assert!(cursor - previous <= 65536);
        if done {
            break;
        }
    }
    let parsed = NativeCommandRef::parse(&output).unwrap();
    assert_eq!(
        (parsed.key, parsed.value),
        (key.as_slice(), value.as_slice())
    );
    let frozen = fixture("coordinator-native-envelope");
    for length in 0..frozen.len() {
        assert!(NativeCommandRef::parse(&frozen[..length]).is_err());
    }
    for (index, value) in [(16, 1), (21, 1), (57, 1), (61, 255)] {
        let mut malformed = frozen.clone();
        malformed[index] = value;
        assert!(NativeCommandRef::parse(&malformed).is_err());
    }
    assert!(
        plan.copy_step(&key[..1], &value, &mut output, &mut cursor)
            .is_err()
    );
    assert!(NativeCommandPlan::new(1, 1, -1, 1_048_576).is_err());
    assert!(NativeCommandPlan::new(1, 1, 0, 63).is_err());
}

#[test]
fn transaction_independent_negative_corpus_executes_rust_validator_and_reducer() {
    let output = std::process::Command::new("python3")
        .arg(format!(
            "{}/tools/coordinator_transaction_oracle.py",
            env!("CARGO_MANIFEST_DIR")
        ))
        .arg("--corpus")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let decode = |hex: &str| -> Vec<u8> {
        assert_eq!(hex.len() % 2, 0);
        hex.as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
            .collect()
    };
    let key = fixture("transaction-key");
    let corpus = String::from_utf8(output.stdout).unwrap();
    let mut count = 0;
    for line in corpus.lines() {
        let fields: Vec<_> = line.split('\t').collect();
        assert_eq!(fields.len(), 3);
        let raw = decode(fields[1]);
        let prior = (fields[2] != "-").then(|| decode(fields[2]));
        let old = prior.as_ref().map(|bytes| {
            Transaction::record(
                crate::codec::state::RecordRef::nested(
                    crate::codec::state::RecordKind::TransactionState,
                    bytes,
                )
                .unwrap(),
            )
        });
        assert!(
            transaction_apply(&raw, &key, old).is_err(),
            "independent negative {} accepted",
            fields[0]
        );
        count += 1;
    }
    assert_eq!(count, 42);
}

#[test]
fn transaction_previous_pid_rotation_requires_exhaustion_in_state_and_snapshot() {
    use crate::codec::state::{RecordKind, RecordRef};
    let raw = fixture("transaction-ready");
    let command = CommandRef::new(&raw, Limits::default().bytes).unwrap();
    let entry = command.entries().next().unwrap().unwrap();
    let ValueRef::Record(original) = entry.field(7, Limits::default()).unwrap() else {
        panic!()
    };
    let key = fixture("transaction-key");
    for epoch in [0i32, 32766, 32767] {
        let mut bytes = vec![0; 2048];
        bytes[..4].copy_from_slice(&[1, 0, 0, 0]);
        let mut writer = crate::codec::FieldWriter::new(&mut bytes[4..]);
        for field in original.fields() {
            let field = field.unwrap();
            let mut replacement = vec![1];
            match field.id {
                3 => replacement.extend_from_slice(&40i64.to_le_bytes()),
                4 => replacement.extend_from_slice(&epoch.to_le_bytes()),
                _ => replacement = field.bytes.to_vec(),
            }
            writer.field(field.id, true, &replacement).unwrap();
        }
        let len = writer.finish().unwrap() + 4;
        bytes.truncate(len);
        let validate = || -> Result<(), crate::codec::CodecError> {
            let record = RecordRef::nested(RecordKind::TransactionState, &bytes)?;
            let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len())?];
            let mut validation = record.validator(Limits::default(), &mut scratch)?;
            while !validation.step(256, 65536)?.done {}
            validation.finish().map(|_| ())
        };
        assert_eq!(validate().is_ok(), epoch == 32767, "state epoch={epoch}");
        let mut snapshot = vec![1, 0, 0, 0];
        snapshot.extend_from_slice(&0i64.to_le_bytes());
        snapshot.extend_from_slice(&1u32.to_le_bytes());
        snapshot.extend_from_slice(&(key.len() as u32).to_le_bytes());
        snapshot.extend_from_slice(&key);
        snapshot.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
        snapshot.extend_from_slice(&bytes);
        let validate_snapshot = || -> Result<(), crate::codec::CodecError> {
            let snapshot =
                crate::codec::coordinator::SnapshotRef::new(&snapshot, Limits::default())?;
            let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len() + key.len() + 24)?];
            let mut validation = snapshot.validator(Limits::default(), &mut scratch)?;
            while !validation.step(256, 65536)?.done {}
            validation.finish_document()
        };
        assert_eq!(
            validate_snapshot().is_ok(),
            epoch == 32767,
            "snapshot epoch={epoch}"
        );
    }
}
