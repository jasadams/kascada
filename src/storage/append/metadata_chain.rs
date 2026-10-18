//! Fixed owner-private metadata physical chain. No serializer or owner installation.
use super::AppendError;
#[cfg(test)]
thread_local! {
    static PUBLICATION_FAILURE: std::cell::Cell<Option<(usize, crate::io::publication::PublicationStage, i32)>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
pub(super) fn fixture_failure_observed()
-> Option<(usize, crate::io::publication::PublicationStage, i32)> {
    PUBLICATION_FAILURE.with(|value| value.take())
}
use crate::{
    disk::{BoundPendingPhysicalDisk, PhysicalDisk},
    io::{
        CloseObservation, CloseWait, FileHandle, PhysicalCloseWitness,
        publication::{NamespaceRetirement, PublicationFailure, PublicationSessionPermit},
    },
    runtime::ShardContext,
    storage::AdmissionScope,
};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Closed CPU declarations; neither variant authorizes an IO mutation.
// Inline fixed domain storage is charged in the exact task frame; boxing would
// add a separate allocation/lifetime on the already accepted serial path.
#[allow(clippy::large_enum_variant)]
pub(super) enum Stage0Expectation {
    Checkpoint {
        generation: u64,
        burn_hash: [u8; 32],
    },
    Roll {
        metadata: crate::cpu::RollMetadata,
        hashes: [[u8; 32]; 3],
    },
}
/// Linear capability minted only after an actual qualified stage-zero barrier.
pub(super) struct Stage0Capability {
    kind: QualifiedDomain,
}
// The containing outcome reserves size_of, including the full typed domain.
#[allow(clippy::large_enum_variant)]
enum QualifiedDomain {
    Checkpoint {
        generation: u64,
        burn_hash: [u8; 32],
    },
    Roll {
        metadata: crate::cpu::RollMetadata,
        hashes: [[u8; 32]; 3],
    },
}
impl Stage0Capability {
    pub(super) fn matches(&self, generation: u64, hash: [u8; 32]) -> bool {
        matches!(&self.kind, QualifiedDomain::Checkpoint { generation: g, burn_hash: h } if *g == generation && *h == hash)
    }
    pub(super) fn matches_roll(
        &self,
        metadata: crate::cpu::RollMetadata,
        hashes: [[u8; 32]; 3],
    ) -> bool {
        matches!(&self.kind, QualifiedDomain::Roll { metadata: m, hashes: h } if *m == metadata && *h == hashes)
    }
    fn matches_expectation(&self, expectation: &Stage0Expectation, hashes: [[u8; 32]; 3]) -> bool {
        match expectation {
            Stage0Expectation::Checkpoint {
                generation,
                burn_hash,
            } => self.matches(*generation, *burn_hash) && hashes[0] == *burn_hash,
            Stage0Expectation::Roll {
                metadata,
                hashes: expected,
            } => hashes == *expected && self.matches_roll(*metadata, *expected),
        }
    }
}
impl Stage0Expectation {
    fn qualify(&self, hashes: [[u8; 32]; 3]) -> Option<Stage0Capability> {
        match self {
            Self::Checkpoint {
                generation,
                burn_hash,
            } if hashes[0] == *burn_hash => Some(Stage0Capability {
                kind: QualifiedDomain::Checkpoint {
                    generation: *generation,
                    burn_hash: *burn_hash,
                },
            }),
            Self::Roll {
                metadata,
                hashes: expected,
            } if hashes == *expected => Some(Stage0Capability {
                kind: QualifiedDomain::Roll {
                    metadata: *metadata,
                    hashes,
                },
            }),
            _ => None,
        }
    }
}
pub(super) struct ChainOutcome {
    pub(super) hashes: [[u8; 32]; 3],
    pub(super) lengths: [usize; 3],
    pub(super) files: [Option<FileHandle>; 3],
    pub(super) physical: [Option<PhysicalDisk>; 3],
    pub(super) displaced: [Option<NamespaceRetirement>; 2],
    pub(super) closes: [Option<CloseObservation>; 2],
    pub(super) failure: Option<AppendError>,
    pub(super) artifact_failure: Option<PublicationFailure>,
    pub(super) scope: AdmissionScope,
    pub(super) published_prefix: usize,
    pub(super) qualified_prefix: usize,
    pub(super) burned: Option<Stage0Capability>,
    #[cfg(test)]
    pub(super) after_stage0: Option<crate::io::publication::FixturePublicationGate>,
    #[cfg(test)]
    pub(super) task_panic_after_stage0: bool,
}
pub(super) struct StateRetirement {
    pub(super) closes: [Option<CloseWait>; 2],
    pub(super) physical: [Option<PhysicalDisk>; 2],
    pub(super) displaced: [Option<NamespaceRetirement>; 2],
    pub(super) closed: [Option<PhysicalCloseWitness>; 2],
    pub(super) failed: bool,
}
impl StateRetirement {
    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), AppendError>> {
        if self.failed {
            return Poll::Ready(Err(AppendError::Offline));
        }
        for index in 0..2 {
            let Some(close) = self.closes[index].as_mut() else {
                continue;
            };
            let closed = match Pin::new(close).poll(cx) {
                Poll::Pending => continue,
                Poll::Ready(Ok(closed)) => closed,
                Poll::Ready(Err(error)) => {
                    self.failed = true;
                    return Poll::Ready(Err(error.into()));
                }
            };
            self.closes[index] = None;
            let disk = self.physical[index].take().expect("retained predecessor");
            let namespace = self.displaced[index].take().expect("exact displaced name");
            if let Err((disk, namespace, closed)) = disk.confirm_removed(namespace, closed) {
                self.physical[index] = Some(disk);
                self.displaced[index] = Some(namespace);
                self.closed[index] = Some(closed);
                self.failed = true;
                return Poll::Ready(Err(AppendError::Offline));
            }
        }
        if self.closes.iter().all(Option::is_none) {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }
}

pub(super) async fn publish(
    ctx: ShardContext,
    plans: PublicationSessionPermit,
    mut pending: [Option<BoundPendingPhysicalDisk>; 3],
    mut outcome: ChainOutcome,
    expectation: Stage0Expectation,
) -> ChainOutcome {
    let mut session = plans.start();
    for (index, pending) in pending.iter_mut().enumerate() {
        if let Err(error) = outcome.scope.validate_accepted(&ctx) {
            outcome.failure = Some(error.into());
            break;
        }
        if index != 0
            && outcome
                .burned
                .as_ref()
                .is_none_or(|g| !g.matches_expectation(&expectation, outcome.hashes))
        {
            outcome.failure = Some(AppendError::Invalid);
            break;
        }
        outcome.physical[index] = Some(pending.take().expect("preclaimed disk").retain());
        if let Err(error) = session.request_next(index) {
            outcome.failure = Some(error.into());
            break;
        }
        let completed = std::future::poll_fn(|cx| session.poll_stage(index, cx)).await;
        let completed = match completed {
            Ok(done) => done,
            Err(error) => {
                outcome.failure = Some(error.into());
                break;
            }
        };
        if completed.bytes_completed != outcome.lengths[index]
            || completed.buffer.as_slice().len() != outcome.lengths[index]
        {
            // Retain the artifact even if completion accounting is impossible.
            // The outcome is still consumed below before fencing.
            outcome.failure = Some(AppendError::Offline);
        }
        match completed.result {
            Ok(mut published) => {
                outcome.published_prefix = index + 1;
                if index == 0 || index == 2 {
                    outcome.displaced[index / 2] = published.take_displaced();
                    if outcome.displaced[index / 2].is_none() {
                        outcome.failure = Some(AppendError::Invalid);
                    }
                }
                let (file, directory, witness) = published.into_parts();
                if !file.matches_identity(
                    outcome.physical[index]
                        .as_ref()
                        .expect("retained")
                        .file_identity()
                        .expect("prebound identity"),
                ) {
                    outcome.failure = Some(AppendError::Invalid);
                }
                outcome.files[index] = Some(file);
                drop(directory);
                if outcome.physical[index]
                    .as_mut()
                    .expect("retained object")
                    .resolve_published(witness)
                    .is_err()
                {
                    outcome.failure = Some(AppendError::Invalid);
                }
                if let Err(error) = outcome.scope.validate_accepted(&ctx) {
                    outcome.failure = Some(error.into());
                }
                if outcome.failure.is_some() {
                    break;
                }
                if index == 0 {
                    let Some(capability) = expectation.qualify(outcome.hashes) else {
                        outcome.failure = Some(AppendError::Invalid);
                        break;
                    };
                    outcome.burned = Some(capability);
                    outcome.qualified_prefix = index + 1;
                    #[cfg(test)]
                    if let Some(gate) = outcome.after_stage0.take()
                        && let Err(error) = gate.owner_wait().await
                    {
                        outcome.failure = Some(AppendError::Io(IoError::System(error)));
                        break;
                    }
                    #[cfg(test)]
                    if outcome.task_panic_after_stage0 {
                        panic!("checkpoint task fixture after durable burn");
                    }
                } else {
                    outcome.qualified_prefix = index + 1;
                }
            }
            Err(failure) => {
                #[cfg(test)]
                PUBLICATION_FAILURE.with(|value| {
                    value.set(Some((
                        index,
                        failure.stage,
                        failure.error.raw_os_error().unwrap_or(0),
                    )))
                });
                outcome.artifact_failure = Some(failure);
                outcome.failure = Some(AppendError::Offline);
                break;
            }
        }
    }
    outcome
}

#[cfg(test)]
use crate::io::IoError;
