//! Bounded no-create reconciliation beneath immutable root-bound directories.
use super::publication::{
    DirectoryHandle, MAX_PUBLICATION_DEPTH, helper_sync, valid_component, verify_root,
};
use super::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileMetadata {
    pub length: u64,
    pub links: u64,
    pub device: u64,
    pub inode: u64,
}
struct FileMetadataJob {
    root: Option<RootLease>,
    fd: i32,
    output: LeasedArc<Completion<std::io::Result<FileMetadata>>>,
    named: Option<(i32, CString)>,
    _name_credit: Lease,
    _box: Lease,
}
impl Dispatchable for FileMetadataJob {
    fn run(self: Box<Self>) {
        let result = (|| {
            if let Some(root) = &self.root {
                verify_root(root)?;
            }
            if let Some((directory, name)) = &self.named {
                super::publication::verify_named_regular(*directory, self.fd, name)?;
            }
            let mut stat: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: exact descriptor held by accepted handle/SharedFd references.
            if unsafe { libc::fstat(self.fd, &mut stat) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            if stat.st_mode & libc::S_IFMT != libc::S_IFREG || stat.st_size < 0 {
                return Err(std::io::Error::from_raw_os_error(libc::EINVAL));
            }
            Ok(FileMetadata {
                length: stat.st_size as u64,
                links: stat.st_nlink,
                device: stat.st_dev,
                inode: stat.st_ino,
            })
        })();
        helper_complete(&self.output, result);
    }
}
struct OpenChildren {
    files: [Option<std::fs::File>; MAX_PUBLICATION_DEPTH],
}
struct OpenChildrenJob {
    root: RootLease,
    parent_fd: i32,
    names: [Option<CString>; MAX_PUBLICATION_DEPTH],
    depth: usize,
    regular: bool,
    read_only: bool,
    sync_path: bool,
    output: LeasedArc<Completion<std::io::Result<OpenChildren>>>,
    _box: Lease,
    _paths: Lease,
}
impl Dispatchable for OpenChildrenJob {
    fn run(self: Box<Self>) {
        let result = (|| {
            verify_root(&self.root)?;
            let mut files = std::array::from_fn(|_| None);
            let mut parent = self.parent_fd;
            if self.sync_path && self.depth == 0 {
                helper_sync(parent)?;
            }
            for (index, slot) in files.iter_mut().enumerate().take(self.depth) {
                let file = super::publication::rooted_open_mode(
                    parent,
                    self.names[index].as_ref().expect("prevalidated name"),
                    !self.regular,
                    false,
                    self.read_only,
                )?;
                if self.sync_path {
                    helper_sync(file.as_raw_fd())?;
                    helper_sync(parent)?;
                }
                parent = file.as_raw_fd();
                *slot = Some(file);
            }
            Ok(OpenChildren { files })
        })();
        helper_complete(&self.output, result);
    }
}
impl IoAdapter {
    /// Finite helper fstat, never owner-side metadata I/O or a claimed length.
    pub fn file_metadata(
        self: &Rc<Self>,
        file: &FileHandle,
    ) -> Result<Receipt<Result<FileMetadata, IoError>>, IoError> {
        self.metadata_inner(file, None)
    }
    /// Exact no-follow regular-name binding to the already owned descriptor.
    /// No new descriptor, ledger or pathname adoption is created.
    pub(crate) fn named_file_metadata(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        file: &FileHandle,
        name: &str,
    ) -> Result<Receipt<Result<FileMetadata, IoError>>, IoError> {
        directory.validate(self)?;
        if !valid_component(name)
            || file
                .core
                .get()
                .root
                .as_ref()
                .is_none_or(|root| root.identity() != directory.root_identity())
        {
            return Err(IoError::Invalid);
        }
        self.metadata_inner(file, Some((directory, name)))
    }
    fn metadata_inner(
        self: &Rc<Self>,
        file: &FileHandle,
        named: Option<(&DirectoryHandle, &str)>,
    ) -> Result<Receipt<Result<FileMetadata, IoError>>, IoError> {
        file.validate(self)?;
        let job = self.reserve(size_of::<FileMetadataJob>() as u64, false)?;
        let file = file.try_clone()?;
        let name_bytes = named.map_or(0, |(_, name)| name.len() + 1);
        let named_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(name_bytes as u64, 0))?;
        let named = named
            .map(|(directory, name)| {
                Ok::<_, IoError>((
                    directory.try_clone()?,
                    CString::new(name).map_err(|_| IoError::Invalid)?,
                ))
            })
            .transpose()?;
        let root = file
            .core
            .get()
            .root
            .as_ref()
            .map(RootLease::try_clone)
            .transpose()?;
        let verification = if root.is_some() {
            Some(
                self.ctx
                    .counts()
                    .budget(Count::FileDescriptors)
                    .try_reserve(Capacity::new(0, 1))?,
            )
        } else {
            None
        };
        let credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<FileMetadataJob>() as u64, 1))?;
        let (receipt, output) = self.helper_output()?;
        let mut waiter = self.ctx.file_helpers().capacity_waiter()?;
        let helpers = self.ctx.file_helpers().clone();
        let (directory_pin, name) = match named {
            Some((directory, name)) => (Some(directory), Some(name)),
            None => (None, None),
        };
        self.launch(job, async move {
            let _verification = verification;
            let named_fd = directory_pin
                .as_ref()
                .map(|directory| directory.file.fd())
                .transpose()?;
            let fd = file.fd().expect("accepted metadata file");
            let mut helper = FileMetadataJob {
                root,
                fd: fd.as_raw_fd(),
                output,
                named: name.map(|name| {
                    (
                        named_fd.as_ref().expect("named directory pin").as_raw_fd(),
                        name,
                    )
                }),
                _name_credit: named_credit,
                _box: credit,
            };
            loop {
                waiter.reset();
                match helpers.dispatch(helper) {
                    Ok(()) => break,
                    Err(compio::driver::DispatchError(returned)) => {
                        helper = returned;
                        if helpers.is_closed() {
                            return Err(IoError::Closed);
                        }
                        waiter.wait().await.map_err(IoError::System)?;
                    }
                }
            }
            let result = receipt.wait()?.await?.map_err(IoError::System);
            drop(directory_pin);
            result
        })
    }
    /// No-create, fixed-depth directory traversal. A missing Active namespace is
    /// an error; this primitive never recreates it from filenames or empty state.
    pub fn open_descendant_directory(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        components: &[&str],
    ) -> Result<Receipt<Result<DirectoryHandle, IoError>>, IoError> {
        self.directory_path(directory, components, false)
    }
    /// Reestablish every existing ancestor child/parent barrier without mkdir.
    pub fn sync_existing_directory_path(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        components: &[&str],
    ) -> Result<Receipt<Result<(), IoError>>, IoError> {
        let (prepared, parent, mut handles, helper, receipt, waiter, verification) =
            self.prepare_children(directory, components, false, true)?;
        let helpers = self.ctx.file_helpers().clone();
        Ok(self.start(prepared, async move {
            let _verification = verification;
            let opened = run_children(&helpers, helper, receipt, waiter).await?;
            for (handle, file) in handles.iter_mut().zip(opened.files) {
                if let Some(file) = file {
                    *handle
                        .as_ref()
                        .expect("preaccepted synced ancestor")
                        .core
                        .get()
                        .fd
                        .borrow_mut() = Some(SharedFd::new(file));
                }
            }
            drop(parent);
            Ok(())
        }))
    }
    fn directory_path(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        components: &[&str],
        sync_path: bool,
    ) -> Result<Receipt<Result<DirectoryHandle, IoError>>, IoError> {
        let (prepared, parent, mut handles, helper, receipt, waiter, verification) =
            self.prepare_children(directory, components, false, sync_path)?;
        let helpers = self.ctx.file_helpers().clone();
        Ok(self.start(prepared, async move {
            let _verification = verification;
            let opened = run_children(&helpers, helper, receipt, waiter).await?;
            if components_empty(&handles) {
                return Ok(parent);
            }
            let mut last = None;
            for (handle, file) in handles.iter_mut().zip(opened.files) {
                if let Some(file) = file {
                    let handle = handle.take().expect("preaccepted child handle");
                    *handle.core.get().fd.borrow_mut() = Some(SharedFd::new(file));
                    last = Some(DirectoryHandle { file: handle });
                }
            }
            // Parent and intervening handles close only after this helper returns.
            drop(parent);
            Ok(last.expect("nonempty validated directory path"))
        }))
    }
    /// Exact root-bound regular-file open with no O_CREAT/O_TRUNC fallback.
    pub fn open_directory_file(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        name: &str,
    ) -> Result<Receipt<Result<FileHandle, IoError>>, IoError> {
        self.open_directory_file_mode(directory, name, false)
    }
    /// Immutable retained files never acquire write access on reopen.
    pub(crate) fn open_directory_file_read_only(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        name: &str,
    ) -> Result<Receipt<Result<FileHandle, IoError>>, IoError> {
        self.open_directory_file_mode(directory, name, true)
    }
    fn open_directory_file_mode(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        name: &str,
        read_only: bool,
    ) -> Result<Receipt<Result<FileHandle, IoError>>, IoError> {
        let (prepared, parent, mut handles, mut helper, receipt, waiter, verification) =
            self.prepare_children(directory, &[name], true, false)?;
        helper.read_only = read_only;
        let helpers = self.ctx.file_helpers().clone();
        Ok(self.start(prepared, async move {
            let _verification = verification;
            let mut opened = run_children(&helpers, helper, receipt, waiter).await?;
            let handle = handles[0].take().expect("preaccepted regular handle");
            *handle.core.get().fd.borrow_mut() = Some(SharedFd::new(
                opened.files[0].take().expect("opened regular file"),
            ));
            drop(parent);
            Ok(handle)
        }))
    }
    fn prepare_children<T: 'static>(
        self: &Rc<Self>,
        directory: &DirectoryHandle,
        components: &[&str],
        regular: bool,
        sync_path: bool,
    ) -> Result<ChildrenPrepared<T>, IoError> {
        directory.validate(self)?;
        if components.len() > MAX_PUBLICATION_DEPTH
            || (regular && components.len() != 1)
            || components.iter().any(|name| !valid_component(name))
        {
            return Err(IoError::Invalid);
        }
        let bytes = components
            .iter()
            .try_fold(0usize, |n, name| n.checked_add(name.len() + 1))
            .ok_or(IoError::Invalid)?;
        let prepared = self.prepare(self.reserve(
            bytes as u64 + size_of::<OpenChildrenJob>() as u64,
            sync_path,
        )?)?;
        let parent = directory.try_clone()?;
        let parent_fd = parent.file.fd()?;
        let root = directory.root().try_clone()?;
        let mut handles = std::array::from_fn(|_| None);
        let mut names = std::array::from_fn(|_| None);
        let box_credit = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(size_of::<OpenChildrenJob>() as u64, 1))?;
        let paths = self
            .ctx
            .memory()
            .pool(Pool::Native)
            .try_reserve(Capacity::new(bytes as u64, 1))?;
        let verification = self
            .ctx
            .counts()
            .budget(Count::FileDescriptors)
            .try_reserve(Capacity::new(0, 1))?;
        for (index, name) in components.iter().enumerate() {
            handles[index] = Some(self.unopened_handle(Some(directory.root().try_clone()?))?);
            names[index] = Some(CString::new(*name).map_err(|_| IoError::Invalid)?);
        }
        let (receipt, output) = self.helper_output()?;
        let waiter = self.ctx.file_helpers().capacity_waiter()?;
        let helper = OpenChildrenJob {
            root,
            parent_fd: parent_fd.as_raw_fd(),
            names,
            depth: components.len(),
            regular,
            read_only: false,
            sync_path,
            output,
            _box: box_credit,
            _paths: paths,
        };
        Ok((
            prepared,
            parent,
            handles,
            helper,
            receipt,
            waiter,
            verification,
        ))
    }
}
type ChildrenPrepared<T> = (
    Prepared<T>,
    DirectoryHandle,
    [Option<FileHandle>; MAX_PUBLICATION_DEPTH],
    OpenChildrenJob,
    Receipt<std::io::Result<OpenChildren>>,
    CapacityWaiter,
    Lease,
);
fn components_empty(handles: &[Option<FileHandle>; MAX_PUBLICATION_DEPTH]) -> bool {
    handles[0].is_none()
}
async fn run_children(
    helpers: &compio::driver::AsyncifyPool,
    mut helper: OpenChildrenJob,
    receipt: Receipt<std::io::Result<OpenChildren>>,
    mut waiter: CapacityWaiter,
) -> Result<OpenChildren, IoError> {
    loop {
        waiter.reset();
        match helpers.dispatch(helper) {
            Ok(()) => break,
            Err(compio::driver::DispatchError(returned)) => {
                helper = returned;
                if helpers.is_closed() {
                    return Err(IoError::Closed);
                }
                waiter.wait().await.map_err(IoError::System)?;
            }
        }
    }
    receipt.wait()?.await?.map_err(IoError::System)
}
