//! Exclusive Linux storage-root lifetime. No formatting or durable identity allocation.
use crate::{
    buffer::{BufferError, OwnedBuffer, SharedBuffer},
    io::{IoAdapter, IoError, Receipt},
    resources::{Pool, ReserveError},
    runtime::{OwnerToken, ShardContext},
    shared::LeasedArc,
};
use std::{
    future::Future,
    os::unix::ffi::OsStrExt,
    path::{Component, Path},
    pin::Pin,
    rc::Rc,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
};

/// Physical root inode witness, distinct from durable DirectoryId/cluster authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RootInode {
    device: u64,
    inode: u64,
}
impl RootInode {
    pub fn device(self) -> u64 {
        self.device
    }
    pub fn inode(self) -> u64 {
        self.inode
    }
    pub(crate) fn new(device: u64, inode: u64) -> Self {
        Self { device, inode }
    }
}
#[derive(Clone, Copy)]
pub(crate) struct Descriptor {
    pub fd: i32,
    pub inode: RootInode,
}
pub(crate) struct RootControl {
    pub input: SharedBuffer,
    pub origin: OwnerToken,
    pub descriptor: OnceLock<Descriptor>,
    pins: AtomicUsize,
    pub(crate) catalog_claimed: AtomicBool,
    waiter: Mutex<Option<Waker>>,
}
/// Send immutable pin; the descriptor remains owned by a tracked owner lifetime task.
/// Its true dup flock guard separately remains supervised through actual joins.
pub struct RootLease {
    pub(crate) control: LeasedArc<RootControl>,
}
impl RootLease {
    /// Existing absolute directory only. All syscall work executes on the bounded
    /// filesystem helper; cancellation drops interest, not accepted acquisition.
    pub fn acquire(
        ctx: &ShardContext,
        io: &Rc<IoAdapter>,
        path: &Path,
    ) -> Result<Receipt<Result<Self, IoError>>, IoError> {
        ctx.validate(&ctx.token()).map_err(|_| IoError::Closed)?;
        let bytes = path.as_os_str().as_bytes();
        if !path.is_absolute()
            || bytes.is_empty()
            || bytes.len() >= 4096
            || bytes.contains(&0)
            || path
                .components()
                .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
        {
            return Err(IoError::Invalid);
        }
        let registration = ctx.try_register_storage_root()?;
        let mut input = OwnedBuffer::try_zeroed(ctx.memory().pool(Pool::Native), bytes.len() + 1)
            .map_err(buffer_error)?;
        input.as_mut_slice()[..bytes.len()].copy_from_slice(bytes);
        let input = input
            .try_share(ctx.memory().pool(Pool::Native))
            .map_err(|(_, e)| buffer_error(e))?;
        let control = LeasedArc::try_new(
            ctx.memory().pool(Pool::Native),
            RootControl {
                input,
                origin: ctx.token(),
                descriptor: OnceLock::new(),
                pins: AtomicUsize::new(0),
                catalog_claimed: AtomicBool::new(false),
                waiter: Mutex::new(None),
            },
        )
        .map_err(|(_, e)| IoError::Admission(e))?;
        io.secure_directory_lock(control, registration)
    }
    pub(crate) fn first(control: LeasedArc<RootControl>) -> Self {
        assert!(control.get().descriptor.get().is_some());
        assert_eq!(control.get().pins.fetch_add(1, Ordering::AcqRel), 0);
        Self { control }
    }
    pub fn try_clone(&self) -> Result<Self, ReserveError> {
        let control = self.control.try_clone()?;
        let count = control
            .get()
            .pins
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                if n == 0 { None } else { n.checked_add(1) }
            })
            .map_err(|_| ReserveError::Impossible)?;
        debug_assert!(count > 0);
        Ok(Self { control })
    }
    pub fn validate(&self, ctx: &ShardContext) -> Result<(), IoError> {
        ctx.validate_assignment(&ctx.token())
            .map_err(|_| IoError::StaleOwner)?;
        if !self.control.get().origin.same_runtime(&ctx.token()) {
            return Err(IoError::StaleOwner);
        }
        Ok(())
    }
    pub fn same_root(&self, other: &Self) -> bool {
        std::ptr::eq(self.control.get(), other.control.get())
    }
    pub fn identity(&self) -> RootInode {
        self.descriptor().inode
    }
    pub(crate) fn descriptor(&self) -> Descriptor {
        *self
            .control
            .get()
            .descriptor
            .get()
            .expect("published root descriptor")
    }
    pub(crate) fn input(&self) -> &[u8] {
        self.control.get().input.as_slice()
    }
}
impl Drop for RootLease {
    fn drop(&mut self) {
        let old = self.control.get().pins.fetch_sub(1, Ordering::AcqRel);
        assert!(old > 0);
        if old == 1 {
            let wake = self
                .control
                .get()
                .waiter
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(wake) = wake {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| wake.wake()));
            }
        }
    }
}
impl std::fmt::Debug for RootLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RootLease")
            .field("inode", &self.identity())
            .finish_non_exhaustive()
    }
}
/// One waiter, allocated before root acquisition. No polling timer or busy loop.
pub(crate) struct RootRetirement {
    pub control: LeasedArc<RootControl>,
}
impl Future for RootRetirement {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut waiter = self
            .control
            .get()
            .waiter
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.control.get().pins.load(Ordering::Acquire) == 0 {
            Poll::Ready(())
        } else {
            *waiter = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
impl Drop for RootRetirement {
    fn drop(&mut self) {
        self.control
            .get()
            .waiter
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }
}

fn buffer_error(error: BufferError) -> IoError {
    match error {
        BufferError::Reservation(error) => IoError::Admission(error),
        BufferError::InvalidLayout => IoError::Invalid,
        BufferError::AllocationFailed => {
            IoError::System(std::io::Error::from_raw_os_error(libc::ENOMEM))
        }
    }
}
