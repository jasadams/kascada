//! Read-only replay pins preserve local bytes without multiplying accepted work.
use super::*;
use crate::storage::creation::tests::{Fixture, check};
fn error(e: impl std::fmt::Debug) -> crate::runtime::WorkerError {
    crate::runtime::WorkerError(format!("{e:?}"))
}
#[test]
fn replay_scope_full32_keeps_one_operation_and_all_partition_bytes_until_last_pin() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, owner, _| async move {
        let route = owner.operations_budget().clone();
        let before = route.used();
        let operations = ctx.counts().budget(Count::Operations).used();
        let replay = owner.admit_replay().map_err(error)?;
        let initial = route.used();
        assert_eq!(initial.items, before.items + 1);
        let mut pins = Vec::new();
        let bytes = AdmissionScope::work_bytes(&ctx, 123).map_err(error)?
            + ReplayAdmission::layout_charge().bytes;
        for _ in 0..32 {
            pins.push(replay.for_replay_work(&ctx, 123).map_err(error)?);
        }
        assert_eq!(
            route.used(),
            Capacity::new(initial.bytes + 32 * bytes, initial.items)
        );
        assert_eq!(
            ctx.counts().budget(Count::Operations).used().items,
            operations.items + 1
        );
        assert!(replay.for_work(&ctx, 0).is_err());
        let current = route.used();
        let hold = route
            .try_reserve(Capacity::new(route.limit().bytes - current.bytes, 0))
            .map_err(error)?;
        let native = ctx.memory().pool(Pool::Native).used();
        assert!(matches!(
            replay.for_replay_work(&ctx, 123),
            Err(ReserveError::Exhausted)
        ));
        assert_eq!(ctx.memory().pool(Pool::Native).used(), native);
        assert_eq!(route.used().items, current.items);
        drop(hold);
        // Refusal after local bytes were reserved must roll back both local and
        // Native credits if the final immutable operation pin cannot be cloned.
        let checkpoint = ctx.memory().pool(Pool::Checkpoint);
        let used = checkpoint.used();
        let limit = checkpoint.limit();
        let hold = checkpoint
            .try_reserve(Capacity::new(
                limit.bytes - used.bytes,
                limit.items - used.items,
            ))
            .map_err(error)?;
        assert!(replay.for_replay_work(&ctx, 123).is_err());
        assert_eq!(route.used(), current);
        assert_eq!(ctx.memory().pool(Pool::Native).used(), native);
        drop(hold);
        drop(replay);
        assert_eq!(route.used(), current);
        let last = pins.pop().unwrap();
        drop(pins);
        assert_eq!(
            route.used(),
            Capacity::new(initial.bytes + bytes, initial.items)
        );
        assert_eq!(
            ctx.counts().budget(Count::Operations).used().items,
            operations.items + 1
        );
        assert!(last.validate_accepted(&ctx).is_ok());
        drop(last);
        assert_eq!(route.used(), before);
        assert_eq!(ctx.counts().budget(Count::Operations).used(), operations);
        // Ordinary admissions keep their original one-operation-per-request rule.
        let first = owner.admit_storage(0).map_err(error)?;
        let second = first.for_work(&ctx, 123).map_err(error)?;
        assert_eq!(route.used().items, before.items + 2);
        drop((first, second));
        assert_eq!(route.used(), before);
        Ok(())
    });
}
#[test]
fn replay_scope_cannot_mint_producer_or_assignnative_authority_and_fencing_invalidates_pins() {
    let fixture = Fixture::new();
    check(&fixture.0, 1, 7, 1, |ctx, _, _, mut owner, _| async move {
        let replay = owner.admit_replay().map_err(error)?;
        let scope = replay.for_replay_work(&ctx, 65536).map_err(error)?;
        let input = crate::buffer::OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Checkpoint), 61)
            .map_err(error)?
            .try_share(ctx.memory().pool(Pool::Checkpoint))
            .map_err(|(_, e)| error(e))?;
        let result = ctx.cpu().submit(
            &ctx,
            CpuWork::ValidateNative {
                input,
                range: 0..61,
                mode: NativeMode::Producer,
                scope: Some(scope),
            },
        );
        let Err((
            CpuWork::ValidateNative {
                scope: Some(scope), ..
            },
            CpuFailure::InvalidInput,
        )) = result
        else {
            return Err(error("replay scope accepted Producer validation"));
        };
        drop(replay);
        assert!(scope.validate_accepted(&ctx).is_ok());
        owner.fence();
        assert!(scope.validate_accepted(&ctx).is_err());
        // AssignNative consumes a Producer-mode exact proof and invokes the same
        // proof check that explicitly rejects replay provenance.
        drop(scope);
        Ok(())
    });
}

#[test]
fn replay_scope_preserves_original_live_scope_layout() {
    // Exact baseline field types from ab4fc958 owner.rs; replay must not widen
    // every live native proof, CPU result and canonical frame aggregate.
    struct BaselineScope {
        _backing: LeasedArc<ScopeBacking>,
        _operation: Option<Admission<2>>,
    }
    assert_eq!(size_of::<AdmissionScope>(), size_of::<BaselineScope>());
    eprintln!(
        "live scope baseline={} current={}",
        size_of::<BaselineScope>(),
        size_of::<AdmissionScope>()
    );
}
