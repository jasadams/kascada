// Compile-time literal fixture inputs; no runtime source-tree mount required.
pub fn literal(name: &str) -> Vec<u8> {
    let text = match name {
        "commit-seal" => include_str!("../fixtures/storage-v1/commit-seal.hex"),
        "coordinator-after-completed" => {
            include_str!("../fixtures/storage-v1/coordinator-after-completed.hex")
        }
        "coordinator-after-issued" => {
            include_str!("../fixtures/storage-v1/coordinator-after-issued.hex")
        }
        "coordinator-after-standalone-deleted" => {
            include_str!("../fixtures/storage-v1/coordinator-after-standalone-deleted.hex")
        }
        "coordinator-completed-key" => {
            include_str!("../fixtures/storage-v1/coordinator-completed-key.hex")
        }
        "coordinator-completed" => include_str!("../fixtures/storage-v1/coordinator-completed.hex"),
        "coordinator-deleted-key" => {
            include_str!("../fixtures/storage-v1/coordinator-deleted-key.hex")
        }
        "coordinator-deleted" => include_str!("../fixtures/storage-v1/coordinator-deleted.hex"),
        "coordinator-final-snapshot" => {
            include_str!("../fixtures/storage-v1/coordinator-final-snapshot.hex")
        }
        "coordinator-issued-again-key" => {
            include_str!("../fixtures/storage-v1/coordinator-issued-again-key.hex")
        }
        "coordinator-issued-again" => {
            include_str!("../fixtures/storage-v1/coordinator-issued-again.hex")
        }
        "coordinator-issued-key" => {
            include_str!("../fixtures/storage-v1/coordinator-issued-key.hex")
        }
        "coordinator-issued" => include_str!("../fixtures/storage-v1/coordinator-issued.hex"),
        "coordinator-offset-commit-key" => {
            include_str!("../fixtures/storage-v1/coordinator-offset-commit-key.hex")
        }
        "coordinator-offset-commit" => {
            include_str!("../fixtures/storage-v1/coordinator-offset-commit.hex")
        }
        "coordinator-offset-expiry-key" => {
            include_str!("../fixtures/storage-v1/coordinator-offset-expiry-key.hex")
        }
        "coordinator-offset-expiry" => {
            include_str!("../fixtures/storage-v1/coordinator-offset-expiry.hex")
        }
        "coordinator-offset-recreate-key" => {
            include_str!("../fixtures/storage-v1/coordinator-offset-recreate-key.hex")
        }
        "coordinator-offset-recreate" => {
            include_str!("../fixtures/storage-v1/coordinator-offset-recreate.hex")
        }
        "coordinator-old-admitted-commit-key" => {
            include_str!("../fixtures/storage-v1/coordinator-old-admitted-commit-key.hex")
        }
        "coordinator-old-admitted-commit" => {
            include_str!("../fixtures/storage-v1/coordinator-old-admitted-commit.hex")
        }
        "coordinator-standalone-deleted-key" => {
            include_str!("../fixtures/storage-v1/coordinator-standalone-deleted-key.hex")
        }
        "coordinator-standalone-deleted" => {
            include_str!("../fixtures/storage-v1/coordinator-standalone-deleted.hex")
        }
        "coordinator-standalone-vector-key" => {
            include_str!("../fixtures/storage-v1/coordinator-standalone-vector-key.hex")
        }
        "coordinator-standalone-vector" => {
            include_str!("../fixtures/storage-v1/coordinator-standalone-vector.hex")
        }
        "coordinator-terminal-key" => {
            include_str!("../fixtures/storage-v1/coordinator-terminal-key.hex")
        }
        "coordinator-terminal" => include_str!("../fixtures/storage-v1/coordinator-terminal.hex"),
        "coordinator-topic-fence-key" => {
            include_str!("../fixtures/storage-v1/coordinator-topic-fence-key.hex")
        }
        "coordinator-topic-fence" => {
            include_str!("../fixtures/storage-v1/coordinator-topic-fence.hex")
        }
        "empty-checkpoint" => include_str!("../fixtures/storage-v1/empty-checkpoint.hex"),
        "epoch-frame" => include_str!("../fixtures/storage-v1/epoch-frame.hex"),
        "epoch-sealed-segment" => include_str!("../fixtures/storage-v1/epoch-sealed-segment.hex"),
        "epoch-start" => include_str!("../fixtures/storage-v1/epoch-start.hex"),
        "fresh-partition-state-payload" => {
            include_str!("../fixtures/storage-v1/fresh-partition-state-payload.hex")
        }
        "internal-checkpoint" => include_str!("../fixtures/storage-v1/internal-checkpoint.hex"),
        "member-65-protocols" => include_str!("../fixtures/storage-v1/member-65-protocols.hex"),
        "populated-checkpoint-payload" => {
            include_str!("../fixtures/storage-v1/populated-checkpoint-payload.hex")
        }
        "populated-checkpoint" => include_str!("../fixtures/storage-v1/populated-checkpoint.hex"),
        "producer-activity" => include_str!("../fixtures/storage-v1/producer-activity.hex"),
        "producer-expire" => include_str!("../fixtures/storage-v1/producer-expire.hex"),
        "projected-empty-epochs-checkpoint" => {
            include_str!("../fixtures/storage-v1/projected-empty-epochs-checkpoint.hex")
        }
        "seal-frame" => include_str!("../fixtures/storage-v1/seal-frame.hex"),
        "segment-header" => include_str!("../fixtures/storage-v1/segment-header.hex"),
        "snapshot-header" => include_str!("../fixtures/storage-v1/snapshot-header.hex"),
        "two-epoch-sealed-segment" => {
            include_str!("../fixtures/storage-v1/two-epoch-sealed-segment.hex")
        }
        _ => panic!("unknown storage fixture: {name}"),
    };
    let chars: String = text
        .lines()
        .map(|s| s.split('#').next().unwrap())
        .collect::<String>()
        .chars()
        .filter(|c| !c.is_whitespace())
        .collect();
    assert_eq!(chars.len() % 2, 0);
    (0..chars.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&chars[i..i + 2], 16).unwrap())
        .collect()
}
