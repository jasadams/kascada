use super::*;
use crate::{
    runtime::WorkerError,
    storage::{
        creation::tests::{Fixture, check},
        reconciliation_custody::ReconciliationCustody,
        snapshot_inspection::SnapshotInspection,
    },
};
use std::{future::poll_fn, task::Poll};
const STABLE: &[u8] = include_bytes!(
    "../../../docs/evidence/kas-18/current-integrated/multiroll-polling/java-none-multiroll-partition.state"
);
const PREPARING: &[u8] = include_bytes!(
    "../../../docs/evidence/kas-18/current-integrated/crash-polling/java-none-stage0-partition.state"
);
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
async fn turn() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}
#[test]
fn actual_stable_and_interrupted_state_project_original_validated_inventory() {
    for (image, preparing, optional) in [
        (STABLE, false, false),
        (PREPARING, true, false),
        (STABLE, false, true),
    ] {
        let f = Fixture::new();
        let mut image = image.to_vec();
        if optional {
            // Derived fixture: one unknown optional TLV, with real envelope CRCs.
            // Full shape validation runs before projection; expected facts are
            // still the independently recorded Stable state.
            let mut header =
                crate::codec::envelope::SnapshotHeader::decode(&image[..112], 1 << 20).unwrap();
            image.extend_from_slice(&9u16.to_le_bytes());
            image.extend_from_slice(&0u16.to_le_bytes());
            image.extend_from_slice(&3u32.to_le_bytes());
            image.extend_from_slice(b"abc");
            header.payload_length = (image.len() - 112) as u64;
            header.payload_crc = crc32c::crc32c(&image[112..]);
            let mut encoded = [0; 112];
            header.encode(&mut encoded, 1 << 20).unwrap();
            image[..112].copy_from_slice(&encoded);
        }
        std::fs::write(f.0.join("partition.state"), image).unwrap();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            receipt.validate_owner(&ctx).map_err(error)?;
            drop(receipt);
            let mut custody = ReconciliationCustody::prepare(owner, io.clone(), &dir, 1)
                .map_err(|r| error(r.error))?;
            let key = custody.import_next().map_err(error)?.await.map_err(error)?;
            let file = custody.file(key).unwrap().file();
            let snapshot =
                SnapshotInspection::prepare(custody.owner(), io.clone(), file, SnapshotKind::State)
                    .map_err(error)?
                    .inspect()
                    .await
                    .map_err(error)?;
            let baseline = ctx.memory().pool(Pool::Checkpoint).used();
            let mut cursor = StateProjection::prepare(&snapshot, custody.owner()).map_err(error)?;
            let paid = ctx.memory().pool(Pool::Checkpoint).used();
            assert_eq!(
                paid.bytes - baseline.bytes,
                StateProjection::operand_bytes() as u64
            );
            assert_eq!(paid.items - baseline.items, 1);
            // Eight required fields occupy eight turns. No partial view is available.
            for _ in 0..8 {
                assert!(!cursor.step(16).map_err(error)?);
                turn().await;
            }
            if optional {
                assert!(!cursor.step(16).map_err(error)?);
                turn().await;
            }
            assert!(cursor.step(16).map_err(error)?);
            let view = cursor.finish().map_err(error)?;
            assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), paid);
            view.validate_file(file).map_err(error)?;
            let fields = view.fields().map_err(error)?;
            assert_eq!(fields.high_water, if preparing { 3 } else { 7 });
            assert_eq!(fields.l, 0);
            assert_eq!(fields.active_generation, if preparing { 0 } else { 6 });
            assert_eq!(fields.lifecycle_operation, [5; 16]);
            assert_eq!(fields.format_revision, 1);
            assert_eq!(snapshot.header().revision, if preparing { 2 } else { 11 });
            assert_eq!(fields.checkpoint.generation, if preparing { 2 } else { 7 });
            assert_eq!(fields.checkpoint.c, if preparing { 0 } else { 9 });
            assert_eq!(
                fields.checkpoint.group_sequence,
                if preparing { 0 } else { 4 }
            );
            assert_eq!(
                fields.checkpoint.byte_position,
                if preparing { 160 } else { 2536 }
            );
            assert_eq!(
                fields.pending,
                preparing.then_some(PendingRoll {
                    operation: [0x5b; 16],
                    old_generation: 1,
                    new_generation: 3,
                    successor_base: 3,
                    predecessor_c: 3,
                })
            );
            assert_eq!(
                fields
                    .checkpoint
                    .sha256
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>(),
                if preparing {
                    "0a04265ca449fce36d180109f24c69fd84026343e432ca25259ed58b239dd3c2"
                } else {
                    "1438b080dde5cd0a717a546538a6e9476aebc56718d5dd76e91afcc40a739049"
                }
            );
            let expected = if preparing {
                vec![(1, 0, 3, 3, 2696, 2), (3, 3, 1, -1, 0, 0)]
            } else {
                vec![
                    (1, 0, 3, 3, 2696, 2),
                    (3, 3, 3, 6, 2536, 3),
                    (5, 6, 3, 9, 2536, 4),
                    (6, 9, 2, -1, 0, 0),
                ]
            };
            assert_eq!(fields.inventory.count as usize, expected.len());
            let mut rows = fields.inventory.iter();
            for e in expected {
                let ArrayItem::Inventory(r) = rows.next().unwrap().map_err(error)? else {
                    panic!("inventory")
                };
                assert_eq!(
                    (
                        r.generation,
                        r.base,
                        r.status,
                        r.terminal_c,
                        r.terminal_seal_end,
                        r.terminal_group_sequence
                    ),
                    e
                );
                turn().await;
            }
            assert!(rows.next().is_none());
            drop(view);
            assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), baseline);
            Ok(())
        });
    }
}

#[test]
fn wrong_snapshot_kind_original_pair_and_ready_scope_are_checked() {
    use crate::{disk::DiskClass, storage::reconciliation_custody::ImportSelection};
    const CP: &[u8] = include_bytes!(
        "../../../docs/evidence/kas-18/current-integrated/multiroll-polling/java-none-multiroll-checkpoint-0000000000000007"
    );
    let f = Fixture::new();
    std::fs::write(f.0.join("partition.state"), STABLE).unwrap();
    std::fs::write(f.0.join("checkpoint-0000000000000007"), CP).unwrap();
    check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
        let receipt = io.root_directory(&root).map_err(error)?;
        let dir = receipt
            .wait()
            .map_err(error)?
            .await
            .map_err(error)?
            .map_err(error)?;
        drop(receipt);
        let mut custody = ReconciliationCustody::prepare(owner, io.clone(), &dir, 2)
            .map_err(|r| error(r.error))?;
        let state_key = custody.import_next().map_err(error)?.await.map_err(error)?;
        let snapshot = SnapshotInspection::prepare(
            custody.owner(),
            io.clone(),
            custody.file(state_key).unwrap().file(),
            SnapshotKind::State,
        )
        .map_err(error)?
        .inspect()
        .await
        .map_err(error)?;
        custody
            .set_remaining_selection(
                &snapshot,
                &[ImportSelection {
                    name: "checkpoint-0000000000000007",
                    class: DiskClass::Checkpoint,
                }],
            )
            .map_err(error)?
            .await
            .map_err(error)?;
        let cp_key = custody.import_next().map_err(error)?.await.map_err(error)?;
        let cp_file = custody.file(cp_key).unwrap().file();
        let cp_snapshot = SnapshotInspection::prepare(
            custody.owner(),
            io.clone(),
            cp_file,
            SnapshotKind::Checkpoint,
        )
        .map_err(error)?
        .inspect()
        .await
        .map_err(error)?;
        let baseline = ctx.memory().pool(Pool::Checkpoint).used();
        assert!(matches!(
            StateProjection::prepare(&cp_snapshot, custody.owner()),
            Err(ProjectionError::Invalid)
        ));
        assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), baseline);
        let mut cursor = StateProjection::prepare(&snapshot, custody.owner()).map_err(error)?;
        while !cursor.step(128).map_err(error)? {
            turn().await;
        }
        let view = cursor.finish().map_err(error)?;
        view.validate_file(custody.file(state_key).unwrap().file())
            .map_err(error)?;
        assert!(view.validate_file(cp_file).is_err());
        custody
            .owner()
            .validation_scope()
            .fence_handle(&ctx)
            .map_err(error)?;
        assert!(view.fields().is_err());
        assert!(
            view.validate_file(custody.file(state_key).unwrap().file())
                .is_err()
        );
        drop(view);
        assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), baseline);
        Ok(())
    });
}
#[test]
fn pressure_incomplete_and_fenced_projection_do_not_expose_partial_fields() {
    for mode in 0..4 {
        let f = Fixture::new();
        std::fs::write(f.0.join("partition.state"), STABLE).unwrap();
        check(&f.0, 1, 7, 1, move |ctx, io, root, owner, _| async move {
            let receipt = io.root_directory(&root).map_err(error)?;
            let dir = receipt
                .wait()
                .map_err(error)?
                .await
                .map_err(error)?
                .map_err(error)?;
            drop(receipt);
            let mut custody = ReconciliationCustody::prepare(owner, io.clone(), &dir, 1)
                .map_err(|r| error(r.error))?;
            let key = custody.import_next().map_err(error)?.await.map_err(error)?;
            let file = custody.file(key).unwrap().file();
            let snapshot =
                SnapshotInspection::prepare(custody.owner(), io.clone(), file, SnapshotKind::State)
                    .map_err(error)?
                    .inspect()
                    .await
                    .map_err(error)?;
            let pool = ctx.memory().pool(Pool::Checkpoint);
            let baseline = pool.used();
            if mode == 0 {
                let limit = pool.limit();
                let held = pool
                    .try_reserve(Capacity::new(limit.bytes - baseline.bytes, 0))
                    .map_err(error)?;
                let full = pool.used();
                assert!(matches!(
                    StateProjection::prepare(&snapshot, custody.owner()),
                    Err(ProjectionError::Pressure)
                ));
                assert_eq!(pool.used(), full);
                drop(held);
            } else {
                let mut cursor =
                    StateProjection::prepare(&snapshot, custody.owner()).map_err(error)?;
                assert!(!cursor.step(16).map_err(error)?);
                if mode == 1 {
                    assert!(cursor.finish().is_err());
                } else if mode == 2 {
                    assert!(cursor.step(15).is_err());
                    assert!(cursor.step(128).is_err());
                    assert!(cursor.finish().is_err());
                } else {
                    custody
                        .owner()
                        .validation_scope()
                        .fence_handle(&ctx)
                        .map_err(error)?;
                    assert!(cursor.step(128).is_err());
                    assert!(cursor.finish().is_err());
                    assert!(StateProjection::prepare(&snapshot, custody.owner()).is_err());
                }
            }
            assert_eq!(pool.used(), baseline);
            Ok(())
        });
    }
}
