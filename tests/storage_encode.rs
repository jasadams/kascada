//! Golden payloads come from the independently authored Python fixtures.
use kascada::codec::{CodecError, state, storage_encode};
#[path = "support/storage_fixtures.rs"]
mod storage_fixtures;
use state::{
    ArrayItem, CheckpointReference, InventoryEntry, Limits, RecordKind, RecordRef, RetryRange,
    SourcePosition, ValidationScratch, ValueRef,
};
use storage_encode::{Checkpoint, PartitionState, Payload, Planner, Producer};

fn encode(payload: Payload<'_>, quantum: usize) -> Vec<u8> {
    let mut planner = Planner::new(payload, Limits::default()).unwrap();
    while !planner.step(1).unwrap() {}
    let plan = planner.finish().unwrap();
    let mut bytes = vec![0xff; plan.encoded_len()];
    let mut cursor = plan.cursor(&mut bytes).unwrap();
    while !cursor.is_done() {
        let before = cursor.position();
        cursor.step(quantum).unwrap();
        assert!(cursor.position() - before <= quantum.min(65_536));
    }
    bytes
}
fn validate(kind: RecordKind, bytes: &[u8]) {
    let mut scratch = vec![0; ValidationScratch::bytes_for(bytes.len()).unwrap()];
    let mut validator = RecordRef::payload(kind, bytes)
        .validator(Limits::default(), &mut scratch)
        .unwrap();
    while !validator.step(128, 65_536).unwrap().done {}
    validator.finish().unwrap();
}
#[test]
fn empty_checkpoint_and_fresh_authority_match_independent_literals() {
    let expected = storage_fixtures::literal("empty-checkpoint");
    let cp = Checkpoint {
        l: 0,
        c: 0,
        source: SourcePosition {
            generation: 1,
            group_sequence: 0,
            byte_position: 160,
        },
        epochs: &[],
        producers: &[],
        coordinator: &[],
        last_broker_time: 0,
    };
    assert_eq!(encode(Payload::Checkpoint(cp), 1), expected[112..]);
    let inventory = [InventoryEntry {
        generation: 1,
        base: 0,
        status: 2,
        terminal_c: -1,
        terminal_seal_end: 0,
        terminal_group_sequence: 0,
    }];
    let state = PartitionState {
        generation_high_water: 2,
        l: 0,
        active_generation: 1,
        inventory: &inventory,
        checkpoint: CheckpointReference {
            generation: 2,
            c: 0,
            group_sequence: 0,
            byte_position: 160,
            sha256: [
                0x0a, 0x04, 0x26, 0x5c, 0xa4, 0x49, 0xfc, 0xe3, 0x6d, 0x18, 0x01, 0x09, 0xf2, 0x4c,
                0x69, 0xfd, 0x84, 0x02, 0x63, 0x43, 0xe4, 0x32, 0xca, 0x25, 0x25, 0x9e, 0xd5, 0x8b,
                0x23, 0x9d, 0xd3, 0xc2,
            ],
        },
        lifecycle_operation: [5; 16],
        format_config_revision: 1,
        pending_roll: None,
    };
    let bytes = encode(Payload::PartitionState(state), 3);
    assert_eq!(
        bytes,
        storage_fixtures::literal("fresh-partition-state-payload")
    );
    validate(RecordKind::PartitionState, &bytes);
}
#[test]
fn populated_checkpoint_serializes_every_typed_field_and_five_wrap_retries() {
    let expected = storage_fixtures::literal("populated-checkpoint-payload");
    let record = RecordRef::payload(RecordKind::Checkpoint, &expected);
    let mut epochs = Vec::new();
    let mut scalar = [0i64; 3];
    let mut source = None;
    let mut coordinator = &[][..];
    let mut p = None;
    let mut retries = Vec::new();
    for field in record.fields() {
        let field = field.unwrap();
        let value = record.field(field.id, Limits::default()).unwrap();
        match (field.id, value) {
            (1, ValueRef::I64(n)) => scalar[0] = n,
            (2, ValueRef::I64(n)) => scalar[1] = n,
            (3, ValueRef::SourcePosition(s)) => source = Some(s),
            (4, ValueRef::Array(a)) => {
                for e in a.iter() {
                    let ArrayItem::Epoch(e) = e.unwrap() else {
                        panic!()
                    };
                    epochs.push(e);
                }
            }
            (5, ValueRef::Array(a)) => {
                for e in a.iter() {
                    let ArrayItem::Producer(e) = e.unwrap() else {
                        panic!()
                    };
                    retries.extend(e.retries().map(std::result::Result::unwrap));
                    p = Some(e);
                }
            }
            (6, ValueRef::CoordinatorSnapshot(s)) => coordinator = s,
            (7, ValueRef::I64(n)) => scalar[2] = n,
            _ => panic!(),
        }
    }
    let p = p.unwrap();
    assert_eq!(retries.len(), 5);
    assert_eq!(
        (retries[0].first_sequence, retries[0].last_sequence),
        (i32::MAX - 1, 0)
    );
    let producers = [Producer {
        producer_id: p.producer_id,
        epoch: p.epoch,
        next_sequence: p.next_sequence,
        last_broker_time: p.last_broker_time,
        activity_revision: p.activity_revision,
        retries: &retries,
    }];
    let cp = Checkpoint {
        l: scalar[0],
        c: scalar[1],
        source: source.unwrap(),
        epochs: &epochs,
        producers: &producers,
        coordinator,
        last_broker_time: scalar[2],
    };
    for quantum in [1, 7, 31, 65_536, usize::MAX] {
        let bytes = encode(Payload::Checkpoint(cp), quantum);
        assert_eq!(bytes, expected);
        validate(RecordKind::Checkpoint, &bytes);
    }
}
#[test]
fn bounded_planning_and_refusal_preserve_inputs_and_output() {
    let retry = RetryRange {
        first_sequence: 0,
        last_sequence: 0,
        base: 0,
        last: 0,
        max_timestamp: 0,
    };
    let retries = [retry; 6];
    let producer = Producer {
        producer_id: 1,
        epoch: 0,
        next_sequence: 1,
        last_broker_time: 0,
        activity_revision: 1,
        retries: &retries,
    };
    let producers = [producer; 129];
    let cp = Checkpoint {
        l: 0,
        c: 1,
        source: SourcePosition {
            generation: 1,
            group_sequence: 1,
            byte_position: 320,
        },
        epochs: &[],
        producers: &producers,
        coordinator: &[],
        last_broker_time: 0,
    };
    let mut planner = Planner::new(Payload::Checkpoint(cp), Limits::default()).unwrap();
    assert_eq!(planner.step(1), Err(CodecError::Length));
    assert_eq!(retries.len(), 6);
    let producers = [Producer {
        retries: &[],
        ..producer
    }; 129];
    let cp = Checkpoint {
        producers: &producers,
        ..cp
    };
    let mut planner = Planner::new(Payload::Checkpoint(cp), Limits::default()).unwrap();
    assert!(!planner.step(usize::MAX).unwrap());
    assert!(planner.step(1).unwrap());
    let plan = planner.finish().unwrap();
    let mut short = vec![0xa5; plan.encoded_len() - 1];
    assert!(matches!(plan.cursor(&mut short), Err(CodecError::Length)));
    assert!(short.iter().all(|b| *b == 0xa5));
    let mut planner = Planner::new(
        Payload::Checkpoint(cp),
        Limits {
            bytes: 1,
            ..Limits::default()
        },
    )
    .unwrap();
    assert!(!planner.step(128).unwrap());
    assert_eq!(planner.step(1), Err(CodecError::Length));
}
#[test]
fn pending_roll_and_multiple_inventory_entries_are_complete() {
    let expected = storage_fixtures::literal("fresh-partition-state-payload");
    let record = RecordRef::payload(RecordKind::PartitionState, &expected);
    let ValueRef::CheckpointReference(checkpoint) = record.field(5, Limits::default()).unwrap()
    else {
        panic!()
    };
    let inventory = [
        InventoryEntry {
            generation: 1,
            base: 0,
            status: 3,
            terminal_c: 7,
            terminal_seal_end: 2048,
            terminal_group_sequence: 5,
        },
        InventoryEntry {
            generation: 3,
            base: 7,
            status: 1,
            terminal_c: -1,
            terminal_seal_end: 0,
            terminal_group_sequence: 0,
        },
    ];
    let payload = PartitionState {
        generation_high_water: 3,
        l: 0,
        active_generation: 0,
        inventory: &inventory,
        checkpoint,
        lifecycle_operation: [5; 16],
        format_config_revision: 9,
        pending_roll: Some(state::PendingRoll {
            operation: [8; 16],
            old_generation: 1,
            new_generation: 3,
            successor_base: 7,
            predecessor_c: 7,
        }),
    };
    let bytes = encode(Payload::PartitionState(payload), 1);
    validate(RecordKind::PartitionState, &bytes);
    let encoded = RecordRef::payload(RecordKind::PartitionState, &bytes);
    let ValueRef::PendingRoll(actual) = encoded.field(8, Limits::default()).unwrap() else {
        panic!()
    };
    assert_eq!(actual, payload.pending_roll);
    let ValueRef::Array(a) = encoded.field(4, Limits::default()).unwrap() else {
        panic!()
    };
    assert_eq!(a.count, 2);
    for (decoded, expected) in a.iter().zip(inventory) {
        let ArrayItem::Inventory(actual) = decoded.unwrap() else {
            panic!()
        };
        assert_eq!(actual, expected);
    }
}

#[test]
fn coordinator_snapshot_is_preserved_in_bounded_direct_copies() {
    let coordinator = storage_fixtures::literal("coordinator-final-snapshot");
    let snapshot =
        kascada::codec::coordinator::SnapshotRef::new(&coordinator, Limits::default()).unwrap();
    let epochs = [state::EpochEntry { epoch: 7, start: 0 }];
    let cp = Checkpoint {
        l: 0,
        c: snapshot.command_offset + 1,
        source: SourcePosition {
            generation: 1,
            group_sequence: 1,
            byte_position: 320,
        },
        epochs: &epochs,
        producers: &[],
        coordinator: &coordinator,
        last_broker_time: 2000,
    };
    let bytes = encode(Payload::Checkpoint(cp), 7);
    let ValueRef::CoordinatorSnapshot(actual) = RecordRef::payload(RecordKind::Checkpoint, &bytes)
        .field(6, Limits::default())
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(actual, coordinator);
    validate(RecordKind::Checkpoint, &bytes);
}
