use super::*;
use crate::{
    codec::envelope::PartitionCommand,
    runtime::WorkerError,
    storage::creation::{
        qualification as creation,
        tests::{Fixture, check},
    },
};
fn error(e: impl ToString) -> WorkerError {
    WorkerError(e.to_string())
}

#[test]
fn authority_oracle_child() {
    let Some(path) = std::env::var_os("KASCADA_AUTHORITY_ORACLE_ROOT") else {
        return;
    };
    check(
        std::path::Path::new(&path),
        1,
        7,
        1,
        |ctx, io, _root, owner, _intent| async move {
            drop(qualification::issue(&ctx, &io, &owner, 42, 46, false).await?);
            Ok(())
        },
    );
}

#[test]
fn durable_reservation_reopens_and_unknown_ids_fail_honestly() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, _root, owner, _intent| async move {
            let (epoch, producers) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
            assert_eq!(
                epoch.command(&owner, 0).map_err(error)?,
                PartitionCommand::EpochStart {
                    leader_epoch: 7,
                    start_offset: 0,
                    catalog_revision: 9
                }
            );
            for pid in [-1, 42, 44, 46] {
                producers.check(&owner, pid).map_err(error)?;
            }
            for pid in [-2, 0, 41, 47, i64::MAX] {
                assert!(matches!(
                    producers.check(&owner, pid),
                    Err(StorageError::UnknownProducer)
                ));
            }
            let empty = KnownProducerAuthority::empty(&owner).map_err(error)?;
            empty.check(&owner, -1).map_err(error)?;
            assert!(matches!(
                empty.check(&owner, 42),
                Err(StorageError::UnknownProducer)
            ));
            assert!(
                qualification::issue(&ctx, &io, &owner, 42, 46, false)
                    .await
                    .is_err()
            );
            Ok(())
        },
    );
    let path = fixture.0.join(qualification::NAME);
    let original = std::fs::read(&path).unwrap();
    assert_eq!(original.len(), qualification::LENGTH);
    assert_eq!(&original[..8], b"KASCQAA1");
    assert_eq!(
        i32::from_le_bytes(original[100..104].try_into().unwrap()),
        7
    );
    assert_eq!(
        i64::from_le_bytes(original[144..152].try_into().unwrap()),
        42
    );
    assert_eq!(
        i64::from_le_bytes(original[152..160].try_into().unwrap()),
        46
    );
    check(
        &fixture.0,
        1,
        7,
        2,
        |ctx, io, _root, owner, _intent| async move {
            // Current runtime/assignment differs; immutable durable authority still
            // matches its incarnation/epoch and is rebound only after strict reopen.
            let (epoch, producers) = qualification::issue(&ctx, &io, &owner, 42, 46, true).await?;
            epoch.validate(&owner).map_err(error)?;
            producers.check(&owner, 42).map_err(error)?;
            assert!(
                qualification::issue(&ctx, &io, &owner, 41, 46, true)
                    .await
                    .is_err()
            );
            Ok(())
        },
    );
    assert_eq!(std::fs::read(&path).unwrap(), original);
    check(
        &fixture.0,
        2,
        9,
        3,
        |ctx, io, _root, owner, _intent| async move {
            // A new volatile epoch/incarnation cannot mint a newer durable grant.
            assert!(
                qualification::issue(&ctx, &io, &owner, 42, 46, true)
                    .await
                    .is_err()
            );
            Ok(())
        },
    );
    assert_eq!(std::fs::read(&path).unwrap(), original);
}

#[test]
fn initial_grant_requires_canonical_preparation_and_exact_creation_epoch() {
    let fixture = Fixture::new();
    for (boot, epoch, assignment) in [(1, 7, 1), (2, 9, 2)] {
        check(
            &fixture.0,
            boot,
            epoch,
            assignment,
            move |ctx, io, root, owner, intent| async move {
                let grant = if boot == 1 {
                    creation::persist_and_issue(&ctx, &io, &root, &owner, intent).await
                } else {
                    creation::recover_and_issue(&ctx, &io, &root, &owner, intent).await
                }
                .map_err(error)?;
                let mut permit = owner
                    .prepare_empty(grant, &io)
                    .map_err(|(_, _, e)| error(e))?;
                // Explicit pressure retries are fixture calls, never replay mutation.
                let mut prepared = None;
                for attempt in 0..4 {
                    let receipt = permit.execute();
                    let result = receipt.wait().map_err(error)?.await.map_err(error)?;
                    drop(receipt);
                    match result {
                        Ok(p) => {
                            prepared = Some(p);
                            break;
                        }
                        Err(f) => match f.into_refusal() {
                            Ok((owner, grant, refusal)) => {
                                if attempt == 3 {
                                    return Err(error(refusal));
                                }
                                compio::time::sleep(std::time::Duration::from_millis(1)).await;
                                permit = owner
                                    .prepare_empty(grant, &io)
                                    .map_err(|(_, _, e)| error(e))?;
                            }
                            Err(f) => return Err(error(f.error)),
                        },
                    }
                }
                let prepared =
                    prepared.ok_or_else(|| error("bounded preparation attempts exhausted"))?;
                if epoch == 7 {
                    let grant = EpochGrant::initial(&prepared).map_err(error)?;
                    assert_eq!(
                        grant.command(prepared.owner(), 0).map_err(error)?,
                        PartitionCommand::EpochStart {
                            leader_epoch: 7,
                            start_offset: 0,
                            catalog_revision: 9
                        }
                    );
                } else {
                    assert!(matches!(
                        EpochGrant::initial(&prepared),
                        Err(StorageError::Scope)
                    ));
                }
                Ok(())
            },
        );
    }
}

#[test]
fn invalid_or_pressured_authority_leaves_namespace_empty() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, _root, owner, _intent| async move {
            assert!(
                qualification::issue(&ctx, &io, &owner, -1, 0, false)
                    .await
                    .is_err()
            );
            assert!(
                qualification::issue(&ctx, &io, &owner, 4, 3, false)
                    .await
                    .is_err()
            );
            let budget = ctx.memory().pool(Pool::Native);
            let held = budget
                .try_reserve(Capacity::new(budget.limit().bytes - budget.used().bytes, 0))
                .unwrap();
            assert!(
                qualification::issue(&ctx, &io, &owner, 42, 46, false)
                    .await
                    .is_err()
            );
            drop(held);
            Ok(())
        },
    );
    assert_eq!(std::fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn damaged_linked_and_foreign_authority_records_cannot_reissue() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, _root, owner, _intent| async move {
            drop(qualification::issue(&ctx, &io, &owner, 42, 46, false).await?);
            Ok(())
        },
    );
    let path = fixture.0.join(qualification::NAME);
    let original = std::fs::read(&path).unwrap();
    let refuse = || {
        check(
            &fixture.0,
            1,
            7,
            2,
            |ctx, io, _root, owner, _intent| async move {
                assert!(
                    qualification::issue(&ctx, &io, &owner, 42, 46, true)
                        .await
                        .is_err()
                );
                Ok(())
            },
        )
    };
    for at in [
        12, 16, 24, 32, 48, 64, 80, 96, 100, 104, 120, 128, 136, 144, 152, 160, 187,
    ] {
        let mut damaged = original.clone();
        damaged[at] ^= 1;
        let crc = crc32c::crc32c(&damaged[..188]);
        damaged[188..].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&path, &damaged).unwrap();
        refuse();
        assert_eq!(std::fs::read(&path).unwrap(), damaged);
    }
    for damaged in [
        original[..191].to_vec(),
        [original.as_slice(), b"x"].concat(),
    ] {
        std::fs::write(&path, &damaged).unwrap();
        refuse();
        assert_eq!(std::fs::read(&path).unwrap(), damaged);
    }
    std::fs::write(&path, &original).unwrap();
    let alias = fixture.0.join("authority-alias");
    std::fs::hard_link(&path, &alias).unwrap();
    refuse();
    assert_eq!(std::fs::read(&path).unwrap(), original);
    std::fs::remove_file(&alias).unwrap();
    std::fs::rename(&path, &alias).unwrap();
    std::os::unix::fs::symlink("authority-alias", &path).unwrap();
    refuse();
    assert!(
        std::fs::symlink_metadata(&path)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(std::fs::read(&alias).unwrap(), original);
}

#[test]
fn authority_cannot_cross_partition_owners_or_fenced_owners() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, root, mut owner, intent| async move {
            let (epoch, producers) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
            let identity = StorageIdentity {
                partition: crate::identity::PartitionId::new(
                    intent.identity.partition.cluster(),
                    intent.identity.partition.topic(),
                    1,
                )
                .unwrap(),
                ..intent.identity
            };
            let binding = Binding {
                partition: identity.partition,
                ..owner.binding().clone()
            };
            let mut routes = crate::routing::Partitions::<1>::new(&ctx).map_err(error)?;
            routes.insert(&ctx, binding.clone()).map_err(error)?;
            let view = super::super::AuthorityInput::new(
                root.identity(),
                identity,
                binding.assignment,
                binding.config,
                binding.epoch,
                owner.authority_revision(),
                owner.authority().broker_incarnation(),
                owner.authority().operation(),
                super::super::AuthorityLifecycle::Preparing,
            )
            .map_err(error)?;
            let limits = &ctx.config().raw().limits;
            let foreign = PartitionOwner::bind(
                &ctx,
                root.try_clone().map_err(error)?,
                routes
                    .claim_storage(&ctx, identity.partition)
                    .map_err(error)?,
                view,
                super::super::TopicLimits {
                    native_bytes: limits.native_batch_bytes as usize,
                    expanded_bytes: limits.expanded_batch_bytes as usize,
                    records: limits.records_per_batch as u32,
                },
            )
            .map_err(error)?;
            assert!(matches!(epoch.validate(&foreign), Err(StorageError::Scope)));
            assert!(matches!(
                producers.check(&foreign, 42),
                Err(StorageError::Scope)
            ));
            epoch.validate(&owner).map_err(error)?;
            producers.check(&owner, 42).map_err(error)?;
            owner.fence();
            assert!(epoch.validate(&owner).is_err());
            assert!(producers.check(&owner, 42).is_err());
            Ok(())
        },
    );
}

#[test]
fn accepted_authority_survives_actual_closing_but_not_fencing() {
    let fixture = Fixture::new();
    check(
        &fixture.0,
        1,
        7,
        1,
        |ctx, io, _root, mut owner, _intent| async move {
            let (epoch, producers) = qualification::issue(&ctx, &io, &owner, 42, 46, false).await?;
            let scope = owner.admit_storage(0).map_err(error)?;
            let task_ctx = ctx.clone();
            // The test supervisor closes the Foundation only after this factory
            // returns. All task/authority/scope resources already exist beforehand.
            ctx.spawn(async move {
                task_ctx.stop()?.await;
                assert!(task_ctx.is_closing());
                assert!(task_ctx.validate(&task_ctx.token()).is_err());
                assert!(epoch.validate(&owner).is_err());
                assert!(producers.validate(&owner).is_err());
                assert!(scope.validate(&task_ctx).is_err());
                epoch.validate_committed(&owner).map_err(error)?;
                producers.validate_committed(&owner).map_err(error)?;
                scope.validate_accepted(&task_ctx).map_err(error)?;
                owner.fence();
                assert!(epoch.validate_committed(&owner).is_err());
                assert!(producers.validate_committed(&owner).is_err());
                assert!(scope.validate_accepted(&task_ctx).is_err());
                Ok(())
            })
            .map_err(error)?;
            Ok(())
        },
    );
}
