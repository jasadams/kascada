//! An append-only journal of JSON lines.
//!
//! Every write is appended as one line (an array of entries) and synced before it
//! returns. Because each write is a single line and writing stops after any
//! failure, only the last line can be torn by a crash. On startup the journal is
//! replayed. When it grows well beyond the number of live entries it is rewritten
//! with only those.
//!
//! The owner keeps the live entries and puts the journal behind a mutex, so that
//! it can hold that lock from deciding what to write until it has applied it.

use crate::log::write_atomically;
use anyhow::{Context, Result};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

pub(crate) struct Journal {
    path: PathBuf,
    /// What errors and warnings call it.
    name: &'static str,
    pub(crate) file: File,
    entries: usize,
    /// Set after a failed write or fsync; the file contents are then unknown and
    /// no more writes are accepted until a restart replays the journal.
    failed: Option<String>,
}

impl Journal {
    /// Give every entry on disk to `replay`, oldest first, and open the journal for
    /// appending. The owner must then `rewrite` it, so that new data never follows a
    /// torn line.
    pub(crate) fn open<E: DeserializeOwned>(
        path: PathBuf,
        name: &'static str,
        mut replay: impl FnMut(E),
    ) -> Result<Self> {
        let data = match std::fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        };
        let mut entries = 0;
        let lines: Vec<&[u8]> = data.split(|b| *b == b'\n').filter(|l| !l.is_empty()).collect();
        let last = lines.len().saturating_sub(1);
        for (n, line) in lines.iter().enumerate() {
            let batch: Vec<E> = match serde_json::from_slice(line) {
                Ok(b) => b,
                // A crash can tear the final write. It was never acknowledged.
                Err(e) if n == last => {
                    tracing::warn!("discarding torn last {name} line: {e}");
                    continue;
                }
                Err(e) => anyhow::bail!("{name} {} is corrupt at line {}: {e}", path.display(), n + 1),
            };
            for entry in batch {
                entries += 1;
                replay(entry);
            }
        }
        Ok(Journal {
            file: open_append(&path)?,
            path,
            name,
            entries,
            failed: None,
        })
    }

    /// Append the entries as one line and sync it.
    pub(crate) fn append<E: Serialize>(&mut self, entries: &[E]) -> Result<()> {
        let mut buf = serde_json::to_vec(entries)?;
        buf.push(b'\n');
        if let Some(e) = &self.failed {
            anyhow::bail!(
                "{} is unwritable after an earlier I/O error ({e}); restart to recover",
                self.name
            );
        }
        if let Err(e) = self.file.write_all(&buf).and_then(|_| self.file.sync_data()) {
            self.failed = Some(e.to_string());
            return Err(e).with_context(|| format!("write {}", self.name));
        }
        self.entries += entries.len();
        Ok(())
    }

    /// Whether it holds so much more than the `live` entries that it should be rewritten.
    pub(crate) fn has_grown(&self, live: usize) -> bool {
        self.entries > 2 * live + 10_000
    }

    /// Replace the journal with these entries.
    pub(crate) fn rewrite<E: Serialize>(&mut self, live: &[E]) -> Result<()> {
        let mut buf = Vec::new();
        for chunk in live.chunks(1000) {
            serde_json::to_writer(&mut buf, chunk)?;
            buf.push(b'\n');
        }
        // After the rename the old file is gone from the directory, so any failure
        // here leaves the open handle pointing at a deleted file: stop writing.
        match write_atomically(&self.path, &buf).and_then(|_| open_append(&self.path)) {
            Ok(file) => {
                self.file = file;
                self.entries = live.len();
                Ok(())
            }
            Err(e) => {
                self.failed = Some(format!("{e:#}"));
                Err(e)
            }
        }
    }

    /// The I/O error that stopped the journal from accepting writes, if there was one.
    pub(crate) fn write_error(&self) -> Option<String> {
        self.failed.clone()
    }
}

#[derive(Serialize, Deserialize)]
struct Change<V> {
    key: String,
    /// `None` removes the key.
    value: Option<V>,
}

/// A journal in which each line replaces or removes the value of one key. It keeps
/// the last value written for each, and rewrites itself from those alone.
pub(crate) struct MapJournal<V> {
    pub(crate) journal: Journal,
    live: BTreeMap<String, V>,
}

impl<V: Serialize + DeserializeOwned> MapJournal<V> {
    pub(crate) fn open(path: PathBuf, name: &'static str) -> Result<Self> {
        let mut live = BTreeMap::new();
        let journal = Journal::open(path, name, |change: Change<V>| {
            match change.value {
                Some(value) => live.insert(change.key, value),
                None => live.remove(&change.key),
            };
        })?;
        let mut map = MapJournal { journal, live };
        map.rewrite()?;
        Ok(map)
    }

    /// The last value written for each key.
    pub(crate) fn live(&self) -> &BTreeMap<String, V> {
        &self.live
    }

    /// Write and sync a key's new value, or its removal. Nothing changes if that fails.
    pub(crate) fn put(&mut self, key: &str, value: Option<V>) -> Result<()> {
        let change = Change {
            key: key.to_string(),
            value,
        };
        self.journal.append(std::slice::from_ref(&change))?;
        match change.value {
            Some(value) => self.live.insert(change.key, value),
            None => self.live.remove(&change.key),
        };
        if self.journal.has_grown(self.live.len())
            // The change is already durable; a failed rewrite only stops later ones.
            && let Err(e) = self.rewrite()
        {
            tracing::error!("{} rewrite failed: {e:#}", self.journal.name);
        }
        Ok(())
    }

    fn rewrite(&mut self) -> Result<()> {
        let live: Vec<Change<&V>> = self
            .live
            .iter()
            .map(|(key, value)| Change {
                key: key.clone(),
                value: Some(value),
            })
            .collect();
        self.journal.rewrite(&live)
    }
}

pub(crate) fn open_append(path: &Path) -> Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("open {}", path.display()))
}
