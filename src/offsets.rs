//! Committed consumer offsets, stored in an append-only journal.
//!
//! Every commit request is appended to `offsets.journal` as one JSON line (an
//! array of entries) and synced before it is acknowledged. Because each write is
//! a single line and writing stops after any failure, only the last line can be
//! torn by a crash. On startup the journal is replayed. When it grows
//! well beyond the number of live entries it is rewritten with only the latest
//! value of each entry.

use crate::log::write_atomically;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedOffset {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: Option<String>,
    pub commit_timestamp: i64,
}

type Key = (String, String, i32);

#[derive(Serialize, Deserialize)]
struct Entry {
    group: String,
    topic: String,
    partition: i32,
    /// `None` removes the committed offset.
    value: Option<CommittedOffset>,
}

struct Journal {
    file: File,
    entries: usize,
    /// Set after a failed write or fsync; the file contents are then unknown and
    /// no more commits are accepted until a restart replays the journal.
    failed: Option<String>,
}

pub struct OffsetStore {
    path: PathBuf,
    offsets: Mutex<HashMap<Key, CommittedOffset>>,
    journal: Mutex<Journal>,
}

pub struct Commit {
    pub topic: String,
    pub partition: i32,
    pub value: CommittedOffset,
}

impl OffsetStore {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join("offsets.journal");
        let mut offsets = HashMap::new();
        let mut entries = 0;
        let data = match std::fs::read(&path) {
            Ok(d) => d,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e).with_context(|| format!("read {}", path.display())),
        };
        {
            let lines: Vec<&[u8]> = data.split(|b| *b == b'\n').filter(|l| !l.is_empty()).collect();
            let last = lines.len().saturating_sub(1);
            for (n, line) in lines.iter().enumerate() {
                let batch: Vec<Entry> = match serde_json::from_slice(line) {
                    Ok(b) => b,
                    // A crash can tear the final write. It was never acknowledged.
                    Err(e) if n == last => {
                        tracing::warn!("discarding torn last offsets journal line: {e}");
                        continue;
                    }
                    Err(e) => anyhow::bail!("offsets journal {} is corrupt at line {}: {e}", path.display(), n + 1),
                };
                for entry in batch {
                    entries += 1;
                    let key = (entry.group, entry.topic, entry.partition);
                    match entry.value {
                        Some(v) => offsets.insert(key, v),
                        None => offsets.remove(&key),
                    };
                }
            }
        }
        let store = OffsetStore {
            path: path.clone(),
            offsets: Mutex::new(offsets),
            journal: Mutex::new(Journal {
                file: open_append(&path)?,
                entries,
                failed: None,
            }),
        };
        // Start from a clean journal so a torn final line is not followed by new data.
        store.compact()?;
        Ok(store)
    }

    pub fn get(&self, group: &str, topic: &str, partition: i32) -> Option<CommittedOffset> {
        self.offsets
            .lock()
            .unwrap()
            .get(&(group.to_string(), topic.to_string(), partition))
            .cloned()
    }

    /// All committed offsets for a group, as (topic, partition, offset).
    pub fn group_offsets(&self, group: &str) -> Vec<(String, i32, CommittedOffset)> {
        let mut out: Vec<_> = self
            .offsets
            .lock()
            .unwrap()
            .iter()
            .filter(|((g, _, _), _)| g == group)
            .map(|((_, t, p), v)| (t.clone(), *p, v.clone()))
            .collect();
        out.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
        out
    }

    pub fn has_group(&self, group: &str) -> bool {
        self.offsets.lock().unwrap().keys().any(|(g, _, _)| g == group)
    }

    /// Durably record a group's commits. Blocking.
    pub fn commit(&self, group: &str, commits: Vec<Commit>) -> Result<()> {
        let entries: Vec<Entry> = commits
            .into_iter()
            .map(|c| Entry {
                group: group.to_string(),
                topic: c.topic,
                partition: c.partition,
                value: Some(c.value),
            })
            .collect();
        self.write(entries)
    }

    /// Remove every committed offset for a topic. Blocking.
    pub fn delete_topic(&self, topic: &str) -> Result<()> {
        let keys: Vec<Key> = self
            .offsets
            .lock()
            .unwrap()
            .keys()
            .filter(|(_, t, _)| t == topic)
            .cloned()
            .collect();
        let entries = keys
            .into_iter()
            .map(|(group, topic, partition)| Entry {
                group,
                topic,
                partition,
                value: None,
            })
            .collect();
        self.write(entries)
    }

    /// The I/O error that stopped the journal from accepting commits, if there was one.
    pub fn write_error(&self) -> Option<String> {
        self.journal.lock().unwrap().failed.clone()
    }

    fn write(&self, entries: Vec<Entry>) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut buf = serde_json::to_vec(&entries)?;
        buf.push(b'\n');
        let mut journal = self.journal.lock().unwrap();
        if let Some(e) = &journal.failed {
            anyhow::bail!("offsets journal is unwritable after an earlier I/O error ({e}); restart to recover");
        }
        if let Err(e) = journal.file.write_all(&buf).and_then(|_| journal.file.sync_data()) {
            journal.failed = Some(e.to_string());
            return Err(e).context("write offsets journal");
        }
        journal.entries += entries.len();
        let mut offsets = self.offsets.lock().unwrap();
        for e in entries {
            let key = (e.group, e.topic, e.partition);
            match e.value {
                Some(v) => offsets.insert(key, v),
                None => offsets.remove(&key),
            };
        }
        let live = offsets.len();
        drop(offsets);
        if journal.entries > 2 * live + 10_000 {
            drop(journal);
            // This commit is already durable; a failed compaction only stops later ones.
            if let Err(e) = self.compact() {
                tracing::error!("offsets journal compaction failed: {e:#}");
            }
        }
        Ok(())
    }

    /// Rewrite the journal with only the latest value of each entry.
    fn compact(&self) -> Result<()> {
        let mut journal = self.journal.lock().unwrap();
        let offsets = self.offsets.lock().unwrap();
        let live: Vec<Entry> = offsets
            .iter()
            .map(|((group, topic, partition), value)| Entry {
                group: group.clone(),
                topic: topic.clone(),
                partition: *partition,
                value: Some(value.clone()),
            })
            .collect();
        let mut buf = Vec::new();
        for chunk in live.chunks(1000) {
            serde_json::to_writer(&mut buf, chunk)?;
            buf.push(b'\n');
        }
        // After the rename the old file is gone from the directory, so any failure
        // here leaves the open handle pointing at a deleted file: stop writing.
        match write_atomically(&self.path, &buf).and_then(|_| open_append(&self.path)) {
            Ok(file) => {
                journal.file = file;
                journal.entries = live.len();
                Ok(())
            }
            Err(e) => {
                journal.failed = Some(format!("{e:#}"));
                Err(e)
            }
        }
    }
}

fn open_append(path: &Path) -> Result<File> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("open {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(topic: &str, partition: i32, offset: i64) -> Commit {
        Commit {
            topic: topic.into(),
            partition,
            value: CommittedOffset {
                offset,
                leader_epoch: -1,
                metadata: None,
                commit_timestamp: 0,
            },
        }
    }

    #[test]
    fn commits_survive_restart_and_torn_lines() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = OffsetStore::open(dir.path()).unwrap();
            s.commit("g", vec![commit("t", 0, 5), commit("t", 1, 7)]).unwrap();
            s.commit("g", vec![commit("t", 0, 9)]).unwrap();
            s.delete_topic("other").unwrap();
        }
        // Simulate a crash in the middle of writing a line.
        let mut f = OpenOptions::new()
            .append(true)
            .open(dir.path().join("offsets.journal"))
            .unwrap();
        // Cut in the middle of a multi-byte character, as a crash can.
        f.write_all("{\"group\":\"gü".as_bytes().split_last().unwrap().1)
            .unwrap();
        drop(f);
        let s = OffsetStore::open(dir.path()).unwrap();
        assert_eq!(s.get("g", "t", 0).unwrap().offset, 9);
        assert_eq!(s.get("g", "t", 1).unwrap().offset, 7);
        s.commit("g", vec![commit("t", 2, 1)]).unwrap();
        s.delete_topic("t").unwrap();
        let s = OffsetStore::open(dir.path()).unwrap();
        assert!(s.get("g", "t", 0).is_none());
        assert!(!s.has_group("g"));
    }

    #[test]
    fn corruption_before_the_last_line_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("offsets.journal"), b"not json\n[]\n").unwrap();
        assert!(OffsetStore::open(dir.path()).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_write_stops_further_commits() {
        let dir = tempfile::tempdir().unwrap();
        let s = OffsetStore::open(dir.path()).unwrap();
        // /dev/full fails every write with ENOSPC.
        s.journal.lock().unwrap().file = OpenOptions::new().append(true).open("/dev/full").unwrap();
        assert!(s.commit("g", vec![commit("t", 0, 1)]).is_err());
        s.journal.lock().unwrap().file = open_append(&dir.path().join("offsets.journal")).unwrap();
        assert!(
            s.commit("g", vec![commit("t", 0, 2)]).is_err(),
            "must not write after a failure"
        );
    }

    #[test]
    fn a_torn_final_write_is_discarded_even_if_it_ends_in_a_newline() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = OffsetStore::open(dir.path()).unwrap();
            s.commit("g", vec![commit("t", 0, 5)]).unwrap();
        }
        // A lost middle page leaves a damaged line whose last page, with its newline, survived.
        let mut f = OpenOptions::new()
            .append(true)
            .open(dir.path().join("offsets.journal"))
            .unwrap();
        f.write_all(b"[{\"group\":\"g\",\x00\x00\x00 \"partition\":0}]\n")
            .unwrap();
        drop(f);
        let s = OffsetStore::open(dir.path()).unwrap();
        assert_eq!(s.get("g", "t", 0).unwrap().offset, 5);
    }

    #[test]
    fn a_failed_compaction_stops_further_commits() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data");
        std::fs::create_dir(&dir).unwrap();
        let s = OffsetStore::open(&dir).unwrap();
        s.commit("g", vec![commit("t", 0, 1)]).unwrap();
        // Move the directory away so the rewrite cannot be created (this fails even for root).
        let moved = root.path().join("moved");
        std::fs::rename(&dir, &moved).unwrap();
        let compacted = s.compact();
        std::fs::rename(&moved, &dir).unwrap();
        assert!(compacted.is_err());
        assert!(
            s.commit("g", vec![commit("t", 0, 2)]).is_err(),
            "must not write after a failed compaction"
        );
        let reopened = OffsetStore::open(&dir).unwrap();
        assert_eq!(reopened.get("g", "t", 0).unwrap().offset, 1);
    }
}
