//! Internal-only physical disposal after canonical durable inventory exclusion.
//! This module cannot publish state or choose an excluded prefix. The canonical
//! checkpoint owner supplies the exact excluded opened descriptor. This module
//! is a PRIVATE child of append::checkpoint, so only the canonical owner can
//! bind disposal after validated durable exclusion; storage callers cannot mint
//! disposal by handing this module an ordinary descriptor/ledger pair.
use crate::storage::{append::AppendError, segment_inventory::StoredFile};
use crate::{
    disk::PhysicalDisk,
    io::{
        CloseObservationReservation, CloseWait, FileHandle, FileIdentity, PhysicalCloseWitness,
        Receipt,
        publication::{DirectoryHandle, NamespaceRetirement, OrphanUnlinkPermit, UnlinkFailure},
    },
    resources::{Capacity, Lease, Pool},
    runtime::ShardContext,
};
use std::{
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

#[cfg(test)]
thread_local! {
    static FAULT: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    static SOURCE_BYTES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static PROGRESS: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
    static FAILURE: std::cell::Cell<Option<(u8, crate::io::publication::UnlinkStage, i32)>> = const { std::cell::Cell::new(None) };
}
#[cfg(test)]
pub(super) fn fixture_progress() -> (u8, Option<(u8, crate::io::publication::UnlinkStage, i32)>) {
    (PROGRESS.with(|v| v.get()), FAILURE.with(|v| v.get()))
}
#[cfg(test)]
pub(super) fn fixture_source_bytes() -> u64 {
    SOURCE_BYTES.with(|v| v.get())
}
#[cfg(test)]
pub(super) fn fixture_reset() {
    SOURCE_BYTES.with(|v| v.set(0));
    PROGRESS.with(|v| v.set(0));
    FAILURE.with(|v| v.set(None));
}
#[cfg(test)]
pub(super) fn fixture_failure(code: u8) {
    fixture_reset();
    FAULT.with(|fault| fault.set(code));
}
/// Fully funded unlink plan whose observer has NOT been claimed. Safe to drop
/// on every reversible pre-publication failure without poisoning later retries.
pub(super) struct Unclaimed {
    identity: FileIdentity,
    observer: CloseObservationReservation,
    permit: OrphanUnlinkPermit,
    credit: Lease,
    #[cfg(test)]
    kind: u8,
}
impl Unclaimed {
    pub(super) fn prepare(
        ctx: &ShardContext,
        io: &Rc<crate::io::IoAdapter>,
        directory: &DirectoryHandle,
        name: &str,
        stored: &StoredFile,
    ) -> Result<Self, AppendError> {
        let credit = ctx
            .memory()
            .pool(Pool::Checkpoint)
            .try_reserve(Capacity::new(
                (size_of::<Self>() + size_of::<Preparation>() + size_of::<Removal>()) as u64,
                1,
            ))
            .map_err(|_| AppendError::Pressure)?;
        let identity = stored.file().identity()?;
        if stored
            .disk()
            .file_identity()
            .is_none_or(|id| !stored.file().matches_identity(id))
            || stored.disk().pending_destination().is_some()
        {
            return Err(AppendError::Damage);
        }
        let permit = io.prepare_orphan_unlink(directory, name, stored.file())?;
        #[cfg(test)]
        let permit = FAULT.with(|fault| {
            let code = fault.get();
            if code != 0 && name.starts_with(if code <= 2 { "checkpoint-" } else { "segment-" }) {
                fault.set(0);
                permit.fixture_failure(code % 2 == 0)
            } else {
                permit
            }
        });
        let observer = stored.file().prepare_close_observation()?;
        Ok(Self {
            identity,
            observer,
            permit,
            credit,
            #[cfg(test)]
            kind: if name.starts_with("checkpoint-") {
                1
            } else {
                2
            },
        })
    }
    pub(super) fn available(&self) -> bool {
        self.observer.available()
    }
    pub(super) fn distinct(&self, other: &Self) -> bool {
        !self.identity.matches(&other.identity)
    }
    #[allow(clippy::result_large_err)]
    pub(super) fn claim(self) -> Result<Preparation, (Self, AppendError)> {
        match self.observer.claim() {
            Ok(close) => Ok(Preparation {
                identity: self.identity,
                close: close.wait(),
                permit: self.permit,
                credit: self.credit,
                #[cfg(test)]
                kind: self.kind,
            }),
            Err((observer, error)) => Err((
                Self {
                    identity: self.identity,
                    observer,
                    permit: self.permit,
                    credit: self.credit,
                    #[cfg(test)]
                    kind: self.kind,
                },
                AppendError::Io(error),
            )),
        }
    }
}

/// All observer/helper/receipt resources exist before namespace mutation.
/// Preparing this capability alone neither authorizes nor attempts unlink.
pub(super) struct Preparation {
    identity: FileIdentity,
    close: CloseWait,
    permit: OrphanUnlinkPermit,
    credit: Lease,
    #[cfg(test)]
    kind: u8,
}
/// Linear custody survives namespace completion until the LAST actual alias
/// closes. A failed/unknown result cannot return any physical object credit.
pub(super) struct Removal {
    file: Option<FileHandle>,
    physical: Option<PhysicalDisk>,
    permit: Option<OrphanUnlinkPermit>,
    receipt: Option<Receipt<Result<NamespaceRetirement, UnlinkFailure>>>,
    close: Option<CloseWait>,
    namespace: Option<NamespaceRetirement>,
    closed: Option<PhysicalCloseWitness>,
    failed: bool,
    _credit: Lease,
    #[cfg(test)]
    kind: u8,
}
impl Preparation {
    /// Caller must already have installed the exact durable excluding state.
    /// Exact original descriptor/ledger custody is checked again before unlink.
    #[allow(clippy::result_large_err)]
    pub(super) fn bind_after_exclusion(
        self,
        stored: StoredFile,
    ) -> Result<Removal, (Self, StoredFile, AppendError)> {
        if !stored.file().matches_identity(&self.identity)
            || stored
                .disk()
                .file_identity()
                .is_none_or(|id| !stored.file().matches_identity(id))
        {
            return Err((self, stored, AppendError::Damage));
        }
        let (file, physical) = stored.into_parts();
        Ok(Removal {
            file: Some(file),
            physical: Some(physical),
            permit: Some(self.permit),
            receipt: None,
            close: Some(self.close),
            namespace: None,
            closed: None,
            failed: false,
            _credit: self.credit,
            #[cfg(test)]
            kind: self.kind,
        })
    }
}
impl Removal {
    pub(super) fn poll(
        &mut self,
        ctx: &ShardContext,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), AppendError>> {
        if self.failed {
            return Poll::Ready(Err(AppendError::Offline));
        }
        if let Some(permit) = self.permit.take() {
            self.receipt = Some(permit.execute());
            // Unlink and its mandatory directory sync run while BOTH canonical
            // and permit-held descriptor references remain live.
        }
        if let Some(receipt) = self.receipt.as_mut() {
            let namespace = match receipt.poll_owned(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(Ok(namespace))) => namespace,
                Poll::Ready(Ok(Err(error))) => {
                    #[cfg(test)]
                    FAILURE.with(|v| {
                        v.set(Some((
                            self.kind,
                            error.stage,
                            error.error.raw_os_error().unwrap_or(0),
                        )))
                    });
                    self.failed = true;
                    return Poll::Ready(Err(AppendError::Io(crate::io::IoError::System(
                        error.error,
                    ))));
                }
                Poll::Ready(Err(error)) => {
                    self.failed = true;
                    return Poll::Ready(Err(AppendError::Io(error)));
                }
            };
            if let Err(error) = receipt.validate_owner(ctx) {
                self.namespace = Some(namespace);
                self.failed = true;
                return Poll::Ready(Err(AppendError::Io(error)));
            }
            self.namespace = Some(namespace);
            #[cfg(test)]
            {
                PROGRESS.with(|v| v.set(v.get() | self.kind));
                if self.kind == 2 {
                    SOURCE_BYTES.with(|v| {
                        v.set(
                            self.physical
                                .as_ref()
                                .expect("paid namespace custody")
                                .charge()
                                .bytes,
                        )
                    });
                }
            }
            self.receipt.take();
            self.file.take(); // Namespace evidence alone does not refund credit.
        }
        if let Some(close) = self.close.as_mut() {
            match Pin::new(close).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Ok(closed)) => {
                    self.closed = Some(closed);
                    self.close.take();
                }
                Poll::Ready(Err(error)) => {
                    self.failed = true;
                    return Poll::Ready(Err(AppendError::Io(error)));
                }
            }
        }
        if let Some(physical) = self.physical.take() {
            let namespace = self
                .namespace
                .take()
                .expect("successful namespace retirement");
            let closed = self.closed.take().expect("actual physical close");
            if let Err((physical, namespace, closed)) = physical.confirm_removed(namespace, closed)
            {
                self.physical = Some(physical);
                self.namespace = Some(namespace);
                self.closed = Some(closed);
                self.failed = true;
                return Poll::Ready(Err(AppendError::Damage));
            }
        }
        Poll::Ready(Ok(()))
    }
}

/// Fixed two-object lane: replaced checkpoint plus at most one prefix source.
/// All fallible helper/descriptor/control allocations precede any unique claim.
pub(super) struct Lane {
    unclaimed: [Option<Unclaimed>; 2],
    claimed: [Option<Preparation>; 2],
}
impl Lane {
    pub(super) fn new(
        checkpoint: Unclaimed,
        source: Option<Unclaimed>,
    ) -> Result<Self, AppendError> {
        if source
            .as_ref()
            .is_some_and(|source| !checkpoint.distinct(source))
        {
            return Err(AppendError::Damage);
        }
        Ok(Self {
            unclaimed: [Some(checkpoint), source],
            claimed: [None, None],
        })
    }
    pub(super) fn distinct_from(&self, identity: &FileIdentity) -> bool {
        self.unclaimed
            .iter()
            .flatten()
            .all(|member| !member.identity.matches(identity))
    }
    pub(super) fn available(&self) -> bool {
        self.unclaimed.iter().flatten().all(Unclaimed::available)
    }
    /// Caller performs availability/distinctness checks for the complete lane,
    /// including current partition.state, immediately before this no-yield loop.
    /// Partial failure retains every claimed and unclaimed capability IN PLACE.
    pub(super) fn claim_all(&mut self) -> Result<(), AppendError> {
        for index in 0..2 {
            if let Some(unclaimed) = self.unclaimed[index].take() {
                match unclaimed.claim() {
                    Ok(preparation) => self.claimed[index] = Some(preparation),
                    Err((unclaimed, error)) => {
                        self.unclaimed[index] = Some(unclaimed);
                        return Err(error);
                    }
                }
            }
        }
        Ok(())
    }
    pub(super) fn take(&mut self, index: usize) -> Option<Preparation> {
        self.claimed[index].take()
    }
}
