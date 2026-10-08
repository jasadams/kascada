//! Preaccepted same-descriptor bounded reads. Storage visibility is caller-owned.
use super::*;

pub(crate) struct ReadPermit {
    io: Rc<IoAdapter>,
    prepared: Prepared<FileCompletion>,
    handle: FileHandle,
    identity: FileIdentity,
    waiter: CapacityWaiter,
    buffer: OwnedBuffer,
    offset: u64,
    layout: Lease,
}
impl IoAdapter {
    #[allow(clippy::result_large_err)]
    pub(crate) fn prepare_read_at(
        self: &Rc<Self>,
        file: &FileHandle,
        buffer: OwnedBuffer,
        offset: u64,
    ) -> Result<ReadPermit, (OwnedBuffer, IoError)> {
        let accepted = (|| {
            file.validate(self)?;
            let end = offset
                .checked_add(buffer.capacity() as u64)
                .ok_or(IoError::Invalid)?;
            if end > i64::MAX as u64 {
                return Err(IoError::Invalid);
            }
            let layout = self
                .ctx
                .memory()
                .pool(Pool::Native)
                .try_reserve(Capacity::new(size_of::<ReadPermit>() as u64, 1))?;
            let prepared = self.prepare(self.reserve(buffer.capacity() as u64, false)?)?;
            let handle = file.try_clone()?;
            let identity = file.identity()?;
            let waiter = self.ctx.file_helpers().capacity_waiter()?;
            Ok::<_, IoError>((prepared, handle, identity, waiter, layout))
        })();
        let (prepared, handle, identity, waiter, layout) = match accepted {
            Ok(parts) => parts,
            Err(error) => return Err((buffer, error)),
        };
        Ok(ReadPermit {
            io: self.clone(),
            prepared,
            handle,
            identity,
            waiter,
            buffer,
            offset,
            layout,
        })
    }
}
impl ReadPermit {
    #[cfg(test)]
    pub(crate) fn fixture_execute_unknown_read(self) -> Receipt<FileCompletion> {
        use super::transfer_tests::{Script, Step};
        let (script, _) = Script::new(&[Step::Limit(1), Step::Error(libc::EIO)]);
        self.execute_inner(Some(script), None)
    }
    pub(crate) fn identity(&self) -> &FileIdentity {
        &self.identity
    }
    pub(crate) fn execute(self) -> Receipt<FileCompletion> {
        self.execute_inner(
            #[cfg(test)]
            None,
            #[cfg(test)]
            None,
        )
    }
    fn execute_inner(
        self,
        #[cfg(test)] script: Option<transfer_tests::Script>,
        #[cfg(test)] pause: Option<tests::Pause>,
    ) -> Receipt<FileCompletion> {
        let Self {
            io,
            prepared,
            handle,
            identity,
            mut waiter,
            buffer,
            offset,
            layout,
        } = self;
        io.start(prepared, async move {
            // Both metadata references and the canonical FileCore remain pinned
            // until the authoritative operation actually completes, even when
            // receipt interest has been detached. No admission occurs here.
            #[cfg(test)]
            if let Some(pause) = pause {
                pause.wait().await;
            }
            let done = transfer_steps(
                &handle,
                buffer,
                offset,
                false,
                &mut waiter,
                #[cfg(test)]
                script,
            )
            .await;
            drop((identity, layout));
            done
        })
    }
}
#[cfg(test)]
mod tests;
