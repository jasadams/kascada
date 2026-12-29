//! Committed consumer offsets, stored in an append-only journal.
//!
//! Every commit request is appended to `offsets.journal` as one JSON line (an
//! array of entries) and synced before it is acknowledged. Because each write is
//! a single line and writing stops after any failure, only the last line can be
//! torn by a crash. On startup the journal is replayed. When it grows
//! well beyond the number of live entries it is rewritten with only the latest
//! value of each entry.
//!
//! An offset belongs to the topic it was committed for, identified by its ID, not
//! only its name: it never counts for a later topic with the same name.

use crate::log::write_atomically;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedOffset {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: Option<String>,
    pub commit_timestamp: i64,
}

type Key = (String, String, i32);
/// Each committed offset with the ID of its topic.
type Offsets = HashMap<Key, (Uuid, CommittedOffset)>;

#[derive(Serialize, Deserialize)]
struct Entry {
    group: String,
    topic: String,
    partition: i32,
    /// Missing from entries written before offsets recorded it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    topic_id: Option<Uuid>,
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
    offsets: Mutex<Offsets>,
    journal: Mutex<Journal>,
}

pub struct Commit {
    pub topic: String,
    /// The topic the commit was accepted for.
    pub topic_id: Uuid,
    pub partition: i32,
    pub value: CommittedOffset,
}

impl OffsetStore {
    /// `current` gives the ID of the topic that has a name now. Offsets of any other
    /// topic are dropped. An offset journalled without an ID is taken to belong to the
    /// current topic, and is rewritten with its ID.
    pub fn open(data_dir: &Path, current: impl Fn(&str) -> Option<Uuid>) -> Result<Self> {
        let path = data_dir.join("offsets.journal");
        let mut journalled = HashMap::new();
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
                        Some(v) => journalled.insert(key, (entry.topic_id, v)),
                        None => journalled.remove(&key),
                    };
                }
            }
        }
        let offsets = journalled
            .into_iter()
            .filter_map(|(key, (id, value))| {
                let now = current(&key.1)?;
                (id.unwrap_or(now) == now).then_some((key, (now, value)))
            })
            .collect();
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

    /// The offset committed for the topic with this name and ID.
    pub fn get(&self, group: &str, topic: &str, topic_id: Uuid, partition: i32) -> Option<CommittedOffset> {
        self.offsets
            .lock()
            .unwrap()
            .get(&(group.to_string(), topic.to_string(), partition))
            .filter(|(id, _)| *id == topic_id)
            .map(|(_, v)| v.clone())
    }

    /// All committed offsets for a group, as (topic, partition, offset). `current`
    /// gives the ID of the topic that has a name now.
    pub fn group_offsets(
        &self,
        group: &str,
        current: impl Fn(&str) -> Option<Uuid>,
    ) -> Vec<(String, i32, CommittedOffset)> {
        let mut out: Vec<_> = self
            .offsets
            .lock()
            .unwrap()
            .iter()
            .filter(|((g, t, _), (id, _))| g == group && current(t) == Some(*id))
            .map(|((_, t, p), (_, v))| (t.clone(), *p, v.clone()))
            .collect();
        out.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
        out
    }

    pub fn has_group(&self, group: &str, current: impl Fn(&str) -> Option<Uuid>) -> bool {
        self.offsets
            .lock()
            .unwrap()
            .iter()
            .any(|((g, t, _), (id, _))| g == group && current(t) == Some(*id))
    }

    /// The groups that have a committed offset, in the sense of `has_group`.
    pub fn groups(&self, current: impl Fn(&str) -> Option<Uuid>) -> BTreeSet<String> {
        self.offsets
            .lock()
            .unwrap()
            .iter()
            .filter(|((_, t, _), (id, _))| current(t) == Some(*id))
            .map(|((g, _, _), _)| g.clone())
            .collect()
    }

    /// Durably record a group's commits. A commit for a topic that no longer exists
    /// is left out, so that it cannot replace one made for its successor. Blocking.
    pub fn commit(&self, group: &str, commits: Vec<Commit>, current: impl Fn(&str) -> Option<Uuid>) -> Result<()> {
        self.write(|_| {
            commits
                .into_iter()
                .filter(|c| current(&c.topic) == Some(c.topic_id))
                .map(|c| Entry {
                    group: group.to_string(),
                    topic: c.topic,
                    partition: c.partition,
                    topic_id: Some(c.topic_id),
                    value: Some(c.value),
                })
                .collect()
        })
    }

    /// Remove every committed offset of a deleted topic. Blocking.
    pub fn delete_topic(&self, topic_id: Uuid) -> Result<()> {
        self.write(|offsets| {
            offsets
                .iter()
                .filter(|(_, (id, _))| *id == topic_id)
                .map(|((group, topic, partition), _)| Entry {
                    group: group.clone(),
                    topic: topic.clone(),
                    partition: *partition,
                    topic_id: None,
                    value: None,
                })
                .collect()
        })
    }

    /// The I/O error that stopped the journal from accepting commits, if there was one.
    pub fn write_error(&self) -> Option<String> {
        self.journal.lock().unwrap().failed.clone()
    }

    /// Append what `entries` returns. It is called with the journal locked, so no
    /// other write can come between what it sees and what it writes.
    fn write(&self, entries: impl FnOnce(&Offsets) -> Vec<Entry>) -> Result<()> {
        let mut journal = self.journal.lock().unwrap();
        let entries = entries(&self.offsets.lock().unwrap());
        if entries.is_empty() {
            return Ok(());
        }
        let mut buf = serde_json::to_vec(&entries)?;
        buf.push(b'\n');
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
            match e.topic_id.zip(e.value) {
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
            .map(|((group, topic, partition), (id, value))| Entry {
                group: group.clone(),
                topic: topic.clone(),
                partition: *partition,
                topic_id: Some(*id),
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

    /// The ID of the one topic that ever had each name, unless a test says otherwise.
    fn id(topic: &str) -> Uuid {
        Uuid::from_u128(topic.bytes().fold(0, |n, b| (n << 8) | u128::from(b)))
    }

    fn current(topic: &str) -> Option<Uuid> {
        Some(id(topic))
    }

    fn open(dir: &Path) -> Result<OffsetStore> {
        OffsetStore::open(dir, current)
    }

    fn commit(topic: &str, partition: i32, offset: i64) -> Commit {
        Commit {
            topic_id: id(topic),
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
            let s = open(dir.path()).unwrap();
            s.commit("g", vec![commit("t", 0, 5), commit("t", 1, 7)], current)
                .unwrap();
            s.commit("g", vec![commit("t", 0, 9)], current).unwrap();
            s.delete_topic(id("other")).unwrap();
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
        let s = open(dir.path()).unwrap();
        assert_eq!(s.get("g", "t", id("t"), 0).unwrap().offset, 9);
        assert_eq!(s.get("g", "t", id("t"), 1).unwrap().offset, 7);
        s.commit("g", vec![commit("t", 2, 1)], current).unwrap();
        s.delete_topic(id("t")).unwrap();
        let s = open(dir.path()).unwrap();
        assert!(s.get("g", "t", id("t"), 0).is_none());
        assert!(!s.has_group("g", current));
    }

    #[test]
    fn corruption_before_the_last_line_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("offsets.journal"), b"not json\n[]\n").unwrap();
        assert!(open(dir.path()).is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_failed_write_stops_further_commits() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path()).unwrap();
        // /dev/full fails every write with ENOSPC.
        s.journal.lock().unwrap().file = OpenOptions::new().append(true).open("/dev/full").unwrap();
        assert!(s.commit("g", vec![commit("t", 0, 1)], current).is_err());
        s.journal.lock().unwrap().file = open_append(&dir.path().join("offsets.journal")).unwrap();
        assert!(
            s.commit("g", vec![commit("t", 0, 2)], current).is_err(),
            "must not write after a failure"
        );
    }

    #[test]
    fn a_torn_final_write_is_discarded_even_if_it_ends_in_a_newline() {
        let dir = tempfile::tempdir().unwrap();
        {
            let s = open(dir.path()).unwrap();
            s.commit("g", vec![commit("t", 0, 5)], current).unwrap();
        }
        // A lost middle page leaves a damaged line whose last page, with its newline, survived.
        let mut f = OpenOptions::new()
            .append(true)
            .open(dir.path().join("offsets.journal"))
            .unwrap();
        f.write_all(b"[{\"group\":\"g\",\x00\x00\x00 \"partition\":0}]\n")
            .unwrap();
        drop(f);
        let s = open(dir.path()).unwrap();
        assert_eq!(s.get("g", "t", id("t"), 0).unwrap().offset, 5);
    }

    #[test]
    fn a_failed_compaction_stops_further_commits() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("data");
        std::fs::create_dir(&dir).unwrap();
        let s = open(&dir).unwrap();
        s.commit("g", vec![commit("t", 0, 1)], current).unwrap();
        // Move the directory away so the rewrite cannot be created (this fails even for root).
        let moved = root.path().join("moved");
        std::fs::rename(&dir, &moved).unwrap();
        let compacted = s.compact();
        std::fs::rename(&moved, &dir).unwrap();
        assert!(compacted.is_err());
        assert!(
            s.commit("g", vec![commit("t", 0, 2)], current).is_err(),
            "must not write after a failed compaction"
        );
        let reopened = open(&dir).unwrap();
        assert_eq!(reopened.get("g", "t", id("t"), 0).unwrap().offset, 1);
    }

    #[test]
    fn a_commit_for_a_deleted_topic_does_not_replace_one_for_its_successor() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path()).unwrap();
        let successor = Uuid::from_u128(1);
        let now = |_: &str| Some(successor);
        let made = |topic_id, offset| Commit {
            topic_id,
            ..commit("t", 0, offset)
        };
        s.commit("g", vec![made(successor, 2)], now).unwrap();
        s.commit("g", vec![made(id("t"), 9)], now).unwrap();
        assert_eq!(s.get("g", "t", successor, 0).unwrap().offset, 2);
    }

    #[test]
    fn removing_a_deleted_topic_keeps_the_offsets_of_its_successor() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path()).unwrap();
        s.commit("g", vec![commit("t", 0, 5)], current).unwrap();
        // A topic of the same name, deleted before this one was created.
        s.delete_topic(Uuid::from_u128(1)).unwrap();
        assert_eq!(s.get("g", "t", id("t"), 0).unwrap().offset, 5);
    }
}
