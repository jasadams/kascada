//! Committed consumer offsets, stored in `offsets.journal` (see `journal.rs`).
//! Every commit request is one line, synced before it is acknowledged.
//!
//! An offset belongs to the topic it was committed for, identified by its ID, not
//! only its name: it never counts for a later topic with the same name.
//!
//! Every commit gets a stamp that always rises, stored as its `commit_timestamp`,
//! which says which of two commits is newer. The clock cannot, as it can be set back.

use crate::handlers::REQUEST_LOG;
use crate::journal::Journal;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::Mutex;
use uuid::Uuid;

// The tests reach into the journal to break it.
#[cfg(all(test, target_os = "linux"))]
use crate::journal::open_append;
#[cfg(test)]
use std::{fs::OpenOptions, io::Write};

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

pub struct OffsetStore {
    offsets: Mutex<Offsets>,
    journal: Mutex<Journal>,
    /// The highest stamp given out or read from a journal.
    stamp: Mutex<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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
        let mut journalled = HashMap::new();
        let mut stamp = 0;
        let path = data_dir.join("offsets.journal");
        let journal = Journal::open(path, "offsets journal", |entry: Entry| {
            let key = (entry.group, entry.topic, entry.partition);
            match entry.value {
                Some(v) => {
                    stamp = stamp.max(v.commit_timestamp);
                    journalled.insert(key, (entry.topic_id, v))
                }
                None => journalled.remove(&key),
            };
        })?;
        let offsets = journalled
            .into_iter()
            .filter_map(|(key, (id, value))| {
                let now = current(&key.1)?;
                (id.unwrap_or(now) == now).then_some((key, (now, value)))
            })
            .collect();
        let store = OffsetStore {
            offsets: Mutex::new(offsets),
            journal: Mutex::new(journal),
            stamp: Mutex::new(stamp),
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

    /// A stamp higher than every one before: the current time, or the last plus one.
    pub fn stamp(&self) -> i64 {
        let mut stamp = self.stamp.lock().unwrap();
        *stamp = crate::log::now_ms().max(*stamp + 1);
        *stamp
    }

    /// Keep later stamps above this one, which another journal holds.
    pub fn seen_stamp(&self, seen: i64) {
        let mut stamp = self.stamp.lock().unwrap();
        *stamp = seen.max(*stamp);
    }

    /// Durably record a group's commits, as made now. A commit for a topic that no
    /// longer exists is left out, so that it cannot replace one made for its
    /// successor. Blocking.
    pub fn commit(&self, group: &str, commits: Vec<Commit>, current: impl Fn(&str) -> Option<Uuid>) -> Result<()> {
        self.write(|_| {
            // Taken with the journal locked, so commits are written in stamp order.
            let stamp = self.stamp();
            commits
                .into_iter()
                .filter(|c| current(&c.topic) == Some(c.topic_id))
                .map(|mut c| {
                    c.value.commit_timestamp = stamp;
                    entry(group.to_string(), c)
                })
                .collect()
        })
    }

    /// Durably record the offsets of a committed transaction, as (group, commit), each
    /// with the stamp it was accepted with. One is left out if the stored offset is
    /// newer, or is this one already, so this can be done again after a crash.
    /// Blocking.
    pub fn commit_accepted(
        &self,
        commits: impl Iterator<Item = (String, Commit)>,
        current: impl Fn(&str) -> Option<Uuid>,
    ) -> Result<()> {
        self.write(|offsets| {
            commits
                .filter(|(_, c)| current(&c.topic) == Some(c.topic_id))
                .filter(|(group, c)| {
                    offsets
                        .get(&(group.clone(), c.topic.clone(), c.partition))
                        .is_none_or(|(id, stored)| {
                            *id != c.topic_id || stored.commit_timestamp < c.value.commit_timestamp
                        })
                })
                .inspect(|(group, c)| {
                    // The fields are only looked up when the event is logged.
                    let stored = || {
                        let key = (group.clone(), c.topic.clone(), c.partition);
                        offsets
                            .get(&key)
                            .filter(|(id, _)| *id == c.topic_id)
                            .map(|(_, v)| v.offset)
                    };
                    tracing::debug!(
                        target: REQUEST_LOG,
                        %group,
                        topic = %c.topic,
                        partition = c.partition,
                        offset = c.value.offset,
                        stored = ?stored(),
                        lowered = stored().is_some_and(|s| s > c.value.offset),
                        "transaction's offset"
                    );
                })
                .map(|(group, c)| entry(group, c))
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

    /// Make the journal's next write fail, with nothing reaching the disk.
    #[cfg(test)]
    pub(crate) fn break_journal(&self, data_dir: &Path) {
        let path = data_dir.join("offsets.journal");
        self.journal.lock().unwrap().file = std::fs::File::open(path).unwrap();
    }

    /// The I/O error that stopped the journal from accepting commits, if there was one.
    pub fn write_error(&self) -> Option<String> {
        self.journal.lock().unwrap().write_error()
    }

    /// Append what `entries` returns. It is called with the journal locked, so no
    /// other write can come between what it sees and what it writes.
    fn write(&self, entries: impl FnOnce(&Offsets) -> Vec<Entry>) -> Result<()> {
        let mut journal = self.journal.lock().unwrap();
        let entries = entries(&self.offsets.lock().unwrap());
        if entries.is_empty() {
            return Ok(());
        }
        journal.append(&entries)?;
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
        if journal.has_grown(live) {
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
        journal.rewrite(&live)
    }
}

fn entry(group: String, c: Commit) -> Entry {
    Entry {
        group,
        topic: c.topic,
        partition: c.partition,
        topic_id: Some(c.topic_id),
        value: Some(c.value),
    }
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

    #[test]
    fn a_journal_written_by_0_1_1_opens_and_keeps_its_format() {
        // Written by a 0.1.1 broker: commits to two topics, then one topic deleted.
        const WRITTEN: &str = r#"[{"group":"g","topic":"kept","partition":0,"topic_id":"c5a535ef-b166-4e20-b2ac-8a53294a35d1","value":{"offset":5,"leader_epoch":-1,"metadata":"","commit_timestamp":1798846231828}}]
[{"group":"g","topic":"dropped","partition":0,"topic_id":"4ca4a285-b6ac-4d3e-b309-4ce9e0625c5c","value":{"offset":3,"leader_epoch":-1,"metadata":"","commit_timestamp":1798846231833}}]
[{"group":"g","topic":"kept","partition":0,"topic_id":"c5a535ef-b166-4e20-b2ac-8a53294a35d1","value":{"offset":9,"leader_epoch":-1,"metadata":"","commit_timestamp":1798846231837}}]
[{"group":"g","topic":"kept","partition":1,"topic_id":"c5a535ef-b166-4e20-b2ac-8a53294a35d1","value":{"offset":7,"leader_epoch":-1,"metadata":"","commit_timestamp":1798846231841}}]
[{"group":"g","topic":"dropped","partition":0,"value":null}]
"#;
        let kept = Uuid::parse_str("c5a535ef-b166-4e20-b2ac-8a53294a35d1").unwrap();
        let now = |topic: &str| (topic == "kept").then_some(kept);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offsets.journal");
        std::fs::write(&path, WRITTEN).unwrap();

        let s = OffsetStore::open(dir.path(), now).unwrap();
        assert_eq!(s.get("g", "kept", kept, 0).unwrap().offset, 9);
        assert_eq!(s.get("g", "kept", kept, 1).unwrap().offset, 7);
        assert_eq!(s.groups(now).len(), 1);

        // Opening rewrites it as one line, in no particular order.
        let entry = |partition: usize| WRITTEN.lines().nth(2 + partition).unwrap().trim_matches(['[', ']']);
        let (a, b) = (entry(0), entry(1));
        let rewritten = std::fs::read_to_string(&path).unwrap();
        assert!(
            rewritten == format!("[{a},{b}]\n") || rewritten == format!("[{b},{a}]\n"),
            "{rewritten}"
        );

        s.delete_topic(kept).unwrap();
        let after = std::fs::read_to_string(&path).unwrap();
        let removed = |p: i32| format!(r#"{{"group":"g","topic":"kept","partition":{p},"value":null}}"#);
        let (a, b) = (removed(0), removed(1));
        let appended = &after[rewritten.len()..];
        assert!(
            appended == format!("[{a},{b}]\n") || appended == format!("[{b},{a}]\n"),
            "{appended}"
        );
    }

    #[test]
    fn a_grown_journal_is_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let s = open(dir.path()).unwrap();
        let lines = || std::fs::read_to_string(dir.path().join("offsets.journal")).unwrap();
        // One live offset allows 10,002 journalled entries.
        s.commit("g", (1..=10_002).map(|n| commit("t", 0, n)).collect(), current)
            .unwrap();
        assert!(lines().len() > 1_000_000);
        s.commit("g", vec![commit("t", 0, 10_003)], current).unwrap();
        assert!(lines().len() < 300, "not rewritten");
        assert_eq!(s.get("g", "t", id("t"), 0).unwrap().offset, 10_003);
    }
}
