//! Actual canonical objects, exact source preservation and charged backing.
use super::*;
use crate::{
    io::IoAdapter,
    resources::Pool,
    storage::{
        creation::{
            CreationIntent, qualification as creation,
            tests::{Fixture, check},
        },
        root::RootLease,
    },
};
use std::rc::Rc;
fn error(e: impl std::fmt::Debug) -> WorkerError {
    WorkerError(format!("{e:?}"))
}
async fn prepared(
    ctx: &ShardContext,
    io: &Rc<IoAdapter>,
    root: &RootLease,
    mut owner: PartitionOwner,
    intent: CreationIntent,
) -> Result<PreparedPartition, WorkerError> {
    let mut grant = creation::persist_and_issue(ctx, io, root, &owner, intent)
        .await
        .map_err(error)?;
    for attempt in 0..4 {
        let permit = owner
            .prepare_empty(grant, io)
            .map_err(|(_, _, e)| error(e))?;
        let receipt = permit.execute();
        let result = receipt.wait().map_err(error)?.await.map_err(error)?;
        drop(receipt);
        match result {
            Ok(p) => return Ok(p),
            Err(f) => match f.into_refusal() {
                Ok((o, g, _)) if attempt < 3 => {
                    owner = o;
                    grant = g;
                    compio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                Ok((_, _, e)) => return Err(error(e)),
                Err(f) => return Err(error(f.error)),
            },
        }
    }
    unreachable!()
}
async fn drain_turns(ctx: &ShardContext) -> Result<(), WorkerError> {
    for _ in 0..64 {
        ctx.reap_bounded()?;
        owner_turn().await;
    }
    Ok(())
}
#[test]
fn initial_restore_preserves_all_actual_files_ledgers_evidence_and_digest() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        8,
        1,
        |ctx, io, root, owner, intent| async move {
            let p = prepared(&ctx, &io, &root, owner, intent).await?;
            let evidence = *p.evidence();
            // Independently frozen SHA of literal fresh state field4 (52 bytes).
            assert_eq!(
                evidence.inventory_sha256(),
                [
                    0x7a, 0x50, 0xc3, 0x1b, 0x2e, 0x04, 0x8a, 0x17, 0xce, 0x2c, 0x15, 0x2b, 0xd8,
                    0x0f, 0x88, 0xee, 0x9f, 0xd2, 0xda, 0x05, 0xc3, 0xce, 0x99, 0x92, 0xe4, 0xae,
                    0xde, 0x56, 0x63, 0x59, 0x46, 0x48
                ]
            );
            let ids = [
                p.files[0].identity().map_err(error)?,
                p.files[1].identity().map_err(error)?,
                p.files[2].identity().map_err(error)?,
            ];
            let physical = ctx.disk().ordinary_used();
            let charges = p.disk.each_ref().map(PhysicalDisk::charge);
            let before = ctx.memory().pool(Pool::Checkpoint).used();
            let initial = InitialInventory::prepare(&ctx, p, 512).map_err(|(_, e)| error(e))?;
            assert_eq!(initial.inventory.capacity(), 512);
            assert_eq!(initial.inventory.len(), 1);
            let header = initial.inventory.row(initial.active).unwrap().header();
            assert_eq!(header, evidence.segment_header());
            assert_eq!(header.leader_epoch, intent.creation_epoch.get());
            assert_ne!(header.leader_epoch, evidence.current_epoch());
            assert!(
                initial
                    .inventory
                    .row(initial.active)
                    .unwrap()
                    .stored
                    .as_ref()
                    .expect("pinned initial")
                    .file
                    .matches_identity(&ids[0])
            );
            assert!(initial.checkpoint.file.matches_identity(&ids[1]));
            assert!(initial.state.file.matches_identity(&ids[2]));
            assert_eq!(ctx.disk().ordinary_used(), physical);
            assert!(ctx.memory().pool(Pool::Checkpoint).used().bytes > before.bytes);
            let p = initial.restore();
            assert_eq!(*p.evidence(), evidence);
            for i in 0..3 {
                assert!(p.files[i].matches_identity(&ids[i]));
                assert_eq!(p.disk[i].charge(), charges[i]);
            }
            drain_turns(&ctx).await?;
            assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), before);
            assert_eq!(ctx.disk().ordinary_used(), physical);
            drop(ids);
            drop(p);
            Ok(())
        },
    );
}
#[test]
fn capacity_and_pressure_refusal_return_original_without_physical_or_memory_change() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let mut p = prepared(&ctx, &io, &root, owner, intent).await?;
            // Preparation publishes its result before every helper/control lease
            // has retired. Exact global-budget comparisons below require actual
            // joins, not a fixed number of owner turns. Only the root lifetime
            // task remains live while this fixture retains its root pins.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                ctx.reap_bounded()?;
                let owner = ctx.snapshot();
                if owner.tasks == 1
                    && owner.helpers.outstanding == 0
                    && io.snapshot().jobs.current.items == 0
                {
                    break;
                }
                assert!(
                    std::time::Instant::now() < deadline,
                    "preparation did not retire: {owner:?}"
                );
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            let identity = p.files[0].identity().map_err(error)?;
            let original = *p.evidence();
            for capacity in [0, 513, usize::MAX] {
                let physical = ctx.disk().ordinary_used();
                let before = ctx.memory().pool(Pool::Checkpoint).used();
                let (returned, e) = InitialInventory::prepare(&ctx, p, capacity)
                    .err()
                    .expect("refused");
                assert_eq!(e, InventoryError::Capacity);
                p = returned;
                assert!(p.files[0].matches_identity(&identity));
                assert_eq!(*p.evidence(), original);
                assert_eq!(ctx.disk().ordinary_used(), physical);
                assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), before);
            }
            let budget = ctx.memory().pool(Pool::Checkpoint);
            let used = budget.used();
            let limit = budget.limit();
            let pressure = budget
                .try_reserve(Capacity::new(
                    limit.bytes - used.bytes,
                    limit.items - used.items,
                ))
                .map_err(error)?;
            let before = budget.used();
            let physical = ctx.disk().ordinary_used();
            let (p, e) = InitialInventory::prepare(&ctx, p, 512)
                .err()
                .expect("pressure");
            assert_eq!(e, InventoryError::Pressure);
            assert_eq!(budget.used(), before);
            assert_eq!(ctx.disk().ordinary_used(), physical);
            assert!(p.files[0].matches_identity(&identity));
            assert_eq!(*p.evidence(), original);
            drop(pressure);
            let operations = ctx.counts().budget(crate::resources::Count::Operations);
            let operation_pressure = operations
                .try_reserve(Capacity::new(
                    0,
                    operations.limit().items - operations.used().items,
                ))
                .map_err(error)?;
            let before = ctx.memory().pool(Pool::Checkpoint).used();
            let native_before = ctx.memory().pool(Pool::Native).used();
            let (p, e) = InitialInventory::prepare(&ctx, p, 512)
                .err()
                .expect("retirement task must be accepted first");
            assert_eq!(e, InventoryError::Pressure);
            assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), before);
            assert_eq!(ctx.memory().pool(Pool::Native).used(), native_before);
            assert_eq!(ctx.disk().ordinary_used(), physical);
            assert!(p.files[0].matches_identity(&identity));
            drop(operation_pressure);
            drop(identity);
            drop(p);
            Ok(())
        },
    );
}
#[test]
fn activation_has_one_ledger_and_generation_qualified_keys_and_separate_cursors() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let p = prepared(&ctx, &io, &root, owner, intent).await?;
            let physical = ctx.disk().ordinary_used();
            let initial = InitialInventory::prepare(&ctx, p, 2).map_err(|(_, e)| error(e))?;
            let first = initial.active;
            // Restoration and recapture creates a different volatile reservation.
            let p = initial.restore();
            let initial = InitialInventory::prepare(&ctx, p, 2).map_err(|(_, e)| error(e))?;
            let mut canonical = initial.activate();
            let key = canonical.writer.source;
            assert_eq!(canonical.inventory.len(), 1);
            assert_eq!(canonical.inventory.capacity(), 2);
            assert!(canonical.inventory.row(first).is_none());
            assert!(canonical.inventory.row_mut(first).is_none());
            assert!(
                canonical
                    .inventory
                    .row(SegmentKey {
                        generation: key.generation + 1,
                        ..key
                    })
                    .is_none()
            );
            assert!(
                canonical
                    .inventory
                    .row(SegmentKey { index: 1, ..key })
                    .is_none()
            );
            let row = canonical.inventory.row(key).expect("canonical row");
            assert_eq!(row.metadata().generation, 1);
            assert_eq!(row.stored().disk().charge().bytes, 160);
            assert!(
                row.stored()
                    .file()
                    .matches_identity(row.stored().disk().file_identity().unwrap())
            );
            assert_eq!(canonical.committed.source, key);
            assert_eq!(canonical.committed.byte_position, 160);
            assert_eq!(canonical.committed.group_sequence, 0);
            let anchor = canonical.committed;
            canonical.writer.byte_position = 999;
            canonical.writer.next_ordinal = 3;
            assert_eq!(canonical.committed, anchor); // cursors are separate, no invented seal.
            assert_eq!(ctx.disk().ordinary_used(), physical);
            drop(canonical);
            drain_turns(&ctx).await?;
            // Conservative physical drop never claims removal of still-live names.
            assert_eq!(ctx.disk().ordinary_used(), physical);
            Ok(())
        },
    );
}

#[test]
fn grown_obligation_is_refused_as_initial_and_returned_with_full_retained_capacity() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let mut p = prepared(&ctx, &io, &root, owner, intent).await?;
            let identity = p.files[0].identity().map_err(error)?;
            // Reserve/retain before a potentially uncertain attempt. This fixture
            // performs no filesystem write and makes no new durability claim.
            p.disk[0]
                .preclaim_growth(ctx.disk(), 1)
                .map_err(error)?
                .retain();
            let physical = ctx.disk().ordinary_used();
            let memory = ctx.memory().pool(Pool::Checkpoint).used();
            let (p, e) = InitialInventory::prepare(&ctx, p, 2)
                .err()
                .expect("changed obligation");
            assert_eq!(e, InventoryError::Binding);
            assert_eq!(p.disk[0].charge(), Capacity::new(161, 1));
            assert!(p.files[0].matches_identity(&identity));
            assert_eq!(ctx.disk().ordinary_used(), physical);
            assert_eq!(ctx.memory().pool(Pool::Checkpoint).used(), memory);
            drop(identity);
            drop(p);
            Ok(())
        },
    );
}

#[test]
fn preaccepted_attachment_and_activation_need_no_remaining_ordinary_credit() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let p = prepared(&ctx, &io, &root, owner, intent).await?;
            let identity = p.files[0].identity().map_err(error)?;
            let evidence = *p.evidence();
            let permit = InventoryPermit::prepare(&ctx, 129).map_err(error)?;
            let checkpoint = ctx.memory().pool(Pool::Checkpoint);
            let native = ctx.memory().pool(Pool::Native);
            let operations = ctx.counts().budget(crate::resources::Count::Operations);
            let pressure_cp = checkpoint
                .try_reserve(Capacity::new(
                    checkpoint.limit().bytes - checkpoint.used().bytes,
                    checkpoint.limit().items - checkpoint.used().items,
                ))
                .map_err(error)?;
            let pressure_native = native
                .try_reserve(Capacity::new(
                    native.limit().bytes - native.used().bytes,
                    native.limit().items - native.used().items,
                ))
                .map_err(error)?;
            let pressure_operations = operations
                .try_reserve(Capacity::new(
                    0,
                    operations.limit().items - operations.used().items,
                ))
                .map_err(error)?;
            let cp_before = checkpoint.used();
            let native_before = native.used();
            let disk_before = ctx.disk().ordinary_used();
            let initial = permit.attach(p).map_err(|(_, _, e)| error(e))?;
            assert_eq!(*initial.evidence(), evidence);
            assert_eq!(initial.metadata().generation, 1);
            let canonical = initial.activate();
            assert_eq!(canonical.inventory.capacity(), 129);
            assert!(
                canonical
                    .inventory
                    .row(canonical.writer.source)
                    .unwrap()
                    .stored()
                    .file()
                    .matches_identity(&identity)
            );
            assert_eq!(checkpoint.used(), cp_before);
            assert_eq!(native.used(), native_before);
            assert_eq!(ctx.disk().ordinary_used(), disk_before);
            drop(pressure_operations);
            drop(pressure_native);
            drop(pressure_cp);
            drop(identity);
            drop(canonical);
            drain_turns(&ctx).await?;
            Ok(())
        },
    );
}
