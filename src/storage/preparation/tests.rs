//! Actual rooted preparation, immutable independent literals, and fresh runtime
//! recovery. Host fixture inspection runs only after every owner/helper joins.
use super::*;
use crate::{
    io::publication::{
        FixturePublicationBoundary as Boundary, FixturePublicationFault as Fault,
        FixturePublicationGate as Gate,
    },
    runtime::WorkerError,
    storage::{
        Phase,
        creation::{
            qualification as q,
            tests::{Fixture, check, definition},
        },
    },
};
use std::{
    future::Future,
    task::Poll,
    time::{Duration, Instant},
};
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}
fn literal(text: &str) -> Vec<u8> {
    let digits: String = text.chars().filter(|c| !c.is_whitespace()).collect();
    (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16).unwrap())
        .collect()
}
fn directory(path: &std::path::Path) -> std::path::PathBuf {
    path.join(Names::new(&definition()).directory())
}
fn assert_bytes(path: &std::path::Path) {
    let path = directory(path);
    let expected = [
        literal(include_str!(
            "../../../tests/fixtures/storage-v1/segment-header.hex"
        )),
        literal(include_str!(
            "../../../tests/fixtures/storage-v1/empty-checkpoint.hex"
        )),
        literal(include_str!(
            "../../../tests/fixtures/storage-v1/fresh-partition-state.hex"
        )),
    ];
    for index in 0..3 {
        assert_eq!(
            std::fs::read(path.join(FINALS[index])).unwrap(),
            expected[index]
        );
    }
    assert_eq!(std::fs::read_dir(path).unwrap().count(), 3);
}
async fn executed(
    mut permit: PreparationPermit,
) -> Result<Result<PreparedPartition, PreparationFailure>, WorkerError> {
    // This fixture caller handles explicit backpressure. The engine itself does
    // not retry failed mutations or hide an unbounded admission queue.
    for attempt in 0..4 {
        let io = Rc::clone(&permit.io);
        let fault = permit.fault;
        let pause = permit.pause.clone();
        let receipt = permit.execute();
        let result = receipt.wait().map_err(error)?.await.map_err(error)?;
        drop(receipt);
        match result {
            Ok(prepared) => return Ok(Ok(prepared)),
            Err(failure) => match failure.into_refusal() {
                Ok((owner, grant, refusal)) if attempt < 3 => {
                    assert_eq!(owner.phase(), Phase::Nonserving);
                    compio::time::sleep(Duration::from_millis(1)).await;
                    permit = owner
                        .prepare_empty(grant, &io)
                        .map_err(|(_, _, e)| error(e))?;
                    permit.fault = fault;
                    permit.pause = pause;
                    let _ = refusal;
                }
                Ok((_, _, refusal)) => return Err(error(refusal)),
                Err(failure) => return Ok(Err(failure)),
            },
        }
    }
    unreachable!("bounded fixture attempts return on their final iteration")
}
async fn prepared(permit: PreparationPermit) -> Result<PreparedPartition, WorkerError> {
    executed(permit)
        .await?
        .map_err(|failure| error(failure.error))
}

#[test]
fn pressure_after_admission_returns_unmutated_owner_and_exact_grant() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            let permit = owner
                .prepare_empty(grant, &io)
                .map_err(|(_, _, e)| error(e))?;
            let budget = ctx.memory().pool(Pool::Native);
            let held = budget
                .try_reserve(Capacity::new(budget.limit().bytes - budget.used().bytes, 0))
                .unwrap();
            let receipt = permit.execute();
            let result = receipt.wait().map_err(error)?.await.map_err(error)?;
            drop(receipt);
            let failure = result
                .err()
                .ok_or_else(|| error("CPU admission pressure was ignored"))?;
            assert!(matches!(
                failure.error,
                PreparationError::Cpu(CpuFailure::Pressure)
            ));
            assert_eq!(failure.owner.phase(), Phase::Nonserving);
            assert_eq!(failure.retained_capacity(), Capacity::ZERO);
            assert_eq!(failure.retained_file_count(), 0);
            let (owner, grant, _) = failure
                .into_refusal()
                .map_err(|_| error("unmutated refusal lost original ownership"))?;
            assert_eq!(grant.intent(), &intent);
            assert_eq!(ctx.disk().ordinary_used(), Capacity::new(272, 1));
            drop(held);
            prepared(
                owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?,
            )
            .await?;
            Ok(())
        },
    );
    assert_bytes(&fixture.0);
}
#[test]
fn empty_preparation_matches_independent_complete_files_after_join() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            let permit = owner
                .prepare_empty(grant, &io)
                .map_err(|(_, _, e)| error(e))?;
            let prepared = prepared(permit).await?;
            assert_eq!(prepared.owner().phase(), Phase::Nonserving);
            assert_eq!(prepared.evidence().identity(), intent.identity);
            assert_eq!(prepared.evidence().operation(), intent.operation);
            assert_eq!(prepared.evidence().root(), root.identity());
            assert_eq!(prepared.root_identity(), root.identity());
            assert_eq!(prepared.retained_capacity(), Capacity::new(724, 3));
            assert_eq!(prepared.retained_file_count(), 3);
            assert_eq!(ctx.disk().ordinary_used(), Capacity::new(996, 4));
            assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
            Ok(())
        },
    );
    assert_bytes(&fixture.0);
}
#[test]
fn complete_preflight_pressure_returns_original_owner_and_grant() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            let budget = ctx.memory().pool(Pool::Native);
            let held = budget
                .try_reserve(Capacity::new(budget.limit().bytes - budget.used().bytes, 0))
                .unwrap();
            let (owner, grant, _) = match owner.prepare_empty(grant, &io) {
                Err(refusal) => refusal,
                Ok(_) => return Err(error("pressure was ignored")),
            };
            assert_eq!(owner.phase(), Phase::Nonserving);
            assert_eq!(grant.intent(), &intent);
            assert_eq!(ctx.disk().ordinary_used(), Capacity::new(272, 1));
            drop(held);
            prepared(
                owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?,
            )
            .await?;
            Ok(())
        },
    );
    assert_bytes(&fixture.0);
}
#[test]
fn every_initial_file_barrier_failure_fences_and_same_intent_resumes() {
    for index in 0..3 {
        for fault in [
            Fault::AncestorSync,
            Fault::Write,
            Fault::FileSync,
            Fault::Rename,
            Fault::DirectorySync,
        ] {
            if index != 0 && fault == Fault::AncestorSync {
                continue;
            }
            let fixture = Fixture::new();
            check(
                &fixture.0,
                1,
                7,
                1,
                move |ctx, io, root, owner, intent| async move {
                    let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .map_err(error)?;
                    let permit = owner
                        .prepare_empty(grant, &io)
                        .map_err(|(_, _, e)| error(e))?
                        .fixture_fail(index, fault);
                    let outcome = executed(permit).await?;
                    let failure = match outcome {
                        Err(failure) => failure,
                        Ok(_) => return Err(error("failed barrier produced receipt")),
                    };
                    assert_eq!(failure.owner.phase(), Phase::Offline);
                    assert!(matches!(failure.error, PreparationError::Publication));
                    Ok(())
                },
            );
            check(
                &fixture.0,
                2,
                9,
                2,
                |ctx, io, root, owner, intent| async move {
                    let grant = q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                        .await
                        .map_err(error)?;
                    let prepared = prepared(
                        owner
                            .prepare_empty(grant, &io)
                            .map_err(|(_, _, e)| error(e))?,
                    )
                    .await?;
                    assert_eq!(prepared.evidence().creation_epoch(), 7);
                    assert_eq!(prepared.evidence().current_epoch(), 9);
                    assert_eq!(prepared.evidence().broker_incarnation(), 2);
                    assert_eq!(prepared.evidence().generation_high_water(), 2);
                    assert_eq!(ctx.disk().ordinary_used(), Capacity::new(996, 4));
                    assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
                    Ok(())
                },
            );
            assert_bytes(&fixture.0);
        }
    }
}
#[test]
fn existing_exact_preparation_resynchronizes_without_rewriting_or_new_generation() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            prepared(
                owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?,
            )
            .await?;
            Ok(())
        },
    );
    let before: Vec<_> = FINALS
        .iter()
        .map(|name| std::fs::read(directory(&fixture.0).join(name)).unwrap())
        .collect();
    check(
        &fixture.0,
        2,
        9,
        2,
        |ctx, io, root, owner, intent| async move {
            let grant = q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            prepared(
                owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?,
            )
            .await?;
            Ok(())
        },
    );
    for (name, old) in FINALS.iter().zip(before) {
        assert_eq!(
            std::fs::read(directory(&fixture.0).join(name)).unwrap(),
            old
        );
    }
}
#[test]
fn missing_published_dependency_or_foreign_final_is_damage_never_fresh_fallback() {
    for missing in [0, 1, 2] {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            |ctx, io, root, owner, intent| async move {
                let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                    .await
                    .map_err(error)?;
                prepared(
                    owner
                        .prepare_empty(grant, &io)
                        .map_err(|(_, _, e)| error(e))?,
                )
                .await?;
                Ok(())
            },
        );
        let path = directory(&fixture.0).join(FINALS[missing]);
        if missing == 2 {
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[160] ^= 1;
            std::fs::write(&path, &bytes).unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
        check(
            &fixture.0,
            2,
            9,
            2,
            |ctx, io, root, owner, intent| async move {
                let grant = q::recover_and_issue(&ctx, &io, &root, &owner, intent)
                    .await
                    .map_err(error)?;
                let permit = owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?;
                let outcome = executed(permit).await?;
                let failure = match outcome {
                    Err(failure) => failure,
                    Ok(_) => return Err(error("damaged existing files were repaired")),
                };
                assert_eq!(failure.owner.phase(), Phase::Offline);
                assert!(matches!(failure.error, PreparationError::Damage));
                Ok(())
            },
        );
        if missing != 2 {
            assert!(!path.exists());
        }
    }
}

async fn at_gate(
    mut permit: PreparationPermit,
    gate: &Gate,
) -> Result<Receipt<Result<PreparedPartition, PreparationFailure>>, WorkerError> {
    for attempt in 0..4 {
        let io = Rc::clone(&permit.io);
        let pause = permit.pause.clone();
        let receipt = permit.execute();
        let deadline = Instant::now() + Duration::from_secs(5);
        let (owner, grant, refusal) = loop {
            if gate.entered() {
                return Ok(receipt);
            }
            let completed = {
                let mut wait = std::pin::pin!(receipt.wait().map_err(error)?);
                std::future::poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx))).await
            };
            if let Poll::Ready(outcome) = completed {
                let failure = outcome
                    .map_err(error)?
                    .err()
                    .ok_or_else(|| error("prepared receipt preceded held publication barrier"))?;
                break failure
                    .into_refusal()
                    .map_err(|failure| error(failure.error))?;
            }
            if Instant::now() >= deadline {
                return Err(error("publication gate was not reached"));
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        };
        drop(receipt);
        if attempt == 3 {
            return Err(error(refusal));
        }
        assert_eq!(owner.phase(), Phase::Nonserving);
        compio::time::sleep(Duration::from_millis(1)).await;
        permit = owner
            .prepare_empty(grant, &io)
            .map_err(|(_, _, e)| error(e))?;
        permit.pause = pause;
    }
    unreachable!("bounded fixture attempts terminate")
}
#[test]
fn no_prepared_receipt_at_intermediate_barriers_and_no_fresh_admission_after_write() {
    for boundary in [
        Boundary::Write,
        Boundary::FileSync,
        Boundary::Rename,
        Boundary::DirectorySync,
    ] {
        let fixture = Fixture::new();
        check(
            &fixture.0,
            1,
            7,
            1,
            move |ctx, io, root, owner, intent| async move {
                let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                    .await
                    .map_err(error)?;
                let gate = Gate::new();
                let permit = owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?
                    .fixture_pause(0, boundary, gate.clone());
                let receipt = at_gate(permit, &gate).await?;
                {
                    let mut wait = std::pin::pin!(receipt.wait().map_err(error)?);
                    let early =
                        std::future::poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx))).await;
                    assert!(
                        early.is_pending(),
                        "prepared receipt preceded remaining durable barriers"
                    );
                }
                let budget = ctx.memory().pool(Pool::Native);
                let held = budget
                    .try_reserve(Capacity::new(budget.limit().bytes - budget.used().bytes, 0))
                    .unwrap();
                gate.release();
                let outcome = receipt.wait().map_err(error)?.await.map_err(error)?;
                drop(receipt);
                drop(held);
                let prepared = outcome.map_err(|failure| error(failure.error))?;
                assert_eq!(prepared.retained_capacity(), Capacity::new(724, 3));
                Ok(())
            },
        );
        assert_bytes(&fixture.0);
    }
}
#[test]
fn lost_reply_interest_does_not_cancel_accepted_preparation_or_refund_disk() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, owner, intent| async move {
            let grant = q::persist_and_issue(&ctx, &io, &root, &owner, intent)
                .await
                .map_err(error)?;
            let gate = Gate::new();
            let permit = owner
                .prepare_empty(grant, &io)
                .map_err(|(_, _, e)| error(e))?
                .fixture_pause(0, Boundary::FileSync, gate.clone());
            let receipt = at_gate(permit, &gate).await?;
            assert_eq!(ctx.counts().budget(Count::SnapshotJobs).used().items, 1);
            drop(receipt);
            assert_eq!(ctx.disk().ordinary_used(), Capacity::new(996, 4));
            gate.release();
            let deadline = Instant::now() + Duration::from_secs(5);
            while ctx.counts().budget(Count::SnapshotJobs).used().items != 0 {
                if Instant::now() >= deadline {
                    return Err(error("accepted work did not retire"));
                }
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(ctx.disk().ordinary_used(), Capacity::new(996, 4));
            assert_eq!(ctx.disk().category_used(DiskClass::Temporary), 0);
            Ok(())
        },
    );
    assert_bytes(&fixture.0);
}
