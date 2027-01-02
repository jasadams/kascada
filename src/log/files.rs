//! The file operations that compaction and its recovery make. They are the standard
//! library's. In a test, [`fault`] can make any one of them fail, as a full or broken
//! disk would.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;

fn operation(_kind: &'static str) -> io::Result<()> {
    #[cfg(test)]
    fault::check(_kind)?;
    Ok(())
}

/// Create an empty file, or empty the one there, to write and read.
pub fn create(path: &Path) -> io::Result<File> {
    operation("create")?;
    OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(path)
}

pub fn write_at(file: &File, data: &[u8], position: u64) -> io::Result<()> {
    operation("write")?;
    file.write_all_at(data, position)
}

pub fn set_len(file: &File, len: u64) -> io::Result<()> {
    operation("set_len")?;
    file.set_len(len)
}

pub fn read_at(file: &File, data: &mut [u8], position: u64) -> io::Result<()> {
    operation("read")?;
    file.read_exact_at(data, position)
}

/// The whole of a file, or `None` when there is none.
pub fn read(path: &Path) -> io::Result<Option<Vec<u8>>> {
    operation("read")?;
    match fs::read(path) {
        Ok(data) => Ok(Some(data)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub fn sync(file: &File) -> io::Result<()> {
    operation("sync")?;
    file.sync_all()
}

pub fn rename(from: &Path, to: &Path) -> io::Result<()> {
    operation("rename")?;
    fs::rename(from, to)
}

/// Remove a file. One that is gone already is no error.
pub fn remove(path: &Path) -> io::Result<()> {
    operation("remove")?;
    match fs::remove_file(path) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// The names of the files in a directory.
pub fn names(dir: &Path) -> io::Result<Vec<String>> {
    operation("list")?;
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        if let Ok(name) = entry?.file_name().into_string() {
            names.push(name);
        }
    }
    Ok(names)
}

pub fn sync_dir(dir: &Path) -> io::Result<()> {
    operation("sync_dir")?;
    File::open(dir)?.sync_all()
}

#[cfg(test)]
pub(crate) mod fault {
    use std::cell::{Cell, RefCell};
    use std::io;

    /// What a test is told of.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Event {
        /// A file operation of this kind is about to be made.
        Operation(&'static str),
        /// A step of compaction is about to take the partition's lock.
        Lock,
    }

    type Watcher = Box<dyn FnMut(Event)>;

    thread_local! {
        /// The operations still to succeed, and whether every later one fails too.
        static PLAN: Cell<Option<(usize, bool)>> = const { Cell::new(None) };
        static FAILED: Cell<bool> = const { Cell::new(false) };
        static WATCHER: RefCell<Option<Watcher>> = const { RefCell::new(None) };
    }

    /// Fail the `n`-th file operation from now on this thread, counting from 1, and
    /// with `persistent` every one after it.
    pub(crate) fn fail_at(n: usize, persistent: bool) {
        PLAN.set(Some((n - 1, persistent)));
        FAILED.set(false);
    }

    /// Let operations succeed again, and say whether one had failed.
    pub(crate) fn clear() -> bool {
        PLAN.set(None);
        FAILED.replace(false)
    }

    /// Call `watcher` for every event on this thread until [`unwatch`].
    pub(crate) fn watch(watcher: impl FnMut(Event) + 'static) {
        WATCHER.set(Some(Box::new(watcher)));
    }

    pub(crate) fn unwatch() {
        WATCHER.set(None);
    }

    pub(crate) fn tell(event: Event) {
        // Taken out while it runs: what it does may be told of too.
        let Some(mut watcher) = WATCHER.take() else {
            return;
        };
        watcher(event);
        WATCHER.set(Some(watcher));
    }

    pub(super) fn check(kind: &'static str) -> io::Result<()> {
        tell(Event::Operation(kind));
        match PLAN.get() {
            None => Ok(()),
            Some((0, persistent)) => {
                if !persistent {
                    PLAN.set(None);
                }
                FAILED.set(true);
                Err(io::Error::other("injected failure"))
            }
            Some((left, persistent)) => {
                PLAN.set(Some((left - 1, persistent)));
                Ok(())
            }
        }
    }
}
