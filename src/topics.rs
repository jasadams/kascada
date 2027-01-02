//! The topic registry: which topics exist, their settings and their partition logs.
//!
//! The list of topics is stored in `topics.json` in the data directory and rewritten
//! atomically on every change. Each partition lives in `<data>/<topic>-<partition>/`.

use crate::log::{AppendError, LogConfig, PartitionLog, Pass, write_atomically};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::watch;
use uuid::Uuid;

/// Topic settings a client may set. Anything else is rejected.
pub const SUPPORTED_CONFIGS: &[&str] = &[
    "cleanup.policy",
    "retention.ms",
    "retention.bytes",
    "segment.bytes",
    "segment.ms",
    "max.message.bytes",
    "delete.retention.ms",
    "min.cleanable.dirty.ratio",
    "min.compaction.lag.ms",
    "max.compaction.lag.ms",
];

/// One partition: its log and a watch channel carrying the high watermark,
/// which fetches wait on.
pub struct Partition {
    pub log: Mutex<PartitionLog>,
    /// Whether the topic is compacted, which is set when it is made and never changes.
    pub compacted: bool,
    pub high_watermark: watch::Sender<i64>,
}

impl Partition {
    fn open(dir: &Path, config: LogConfig) -> Result<Self> {
        let compacted = config.compact;
        let log = PartitionLog::open(dir, config)?;
        let (tx, _) = watch::channel(log.log_end_offset());
        Ok(Partition {
            log: Mutex::new(log),
            compacted,
            high_watermark: tx,
        })
    }

    /// The share of the partition that waits for compaction, if a pass is due. Blocking.
    pub fn due(&self, now: i64) -> Result<Option<f64>> {
        crate::log::due(&self.log, now)
    }

    /// Keep the latest record of every key in the sealed segments. Blocking.
    pub fn compact(&self, now: i64, stop: &AtomicBool) -> Result<Pass> {
        crate::log::compact(&self.log, now, stop)
    }

    /// Write a commit or abort marker and wake the fetches that wait on this partition.
    /// Blocking: it syncs the log.
    pub fn write_marker(&self, producer_id: i64, epoch: i16, commit: bool) -> Result<i64, AppendError> {
        let mut log = self.log.lock().unwrap();
        let offset = log.write_marker(producer_id, epoch, commit)?;
        self.high_watermark.send_replace(log.log_end_offset());
        Ok(offset)
    }
}

pub struct Topic {
    pub name: String,
    pub id: Uuid,
    pub partitions: Vec<Arc<Partition>>,
    pub configs: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct StoredTopic {
    name: String,
    id: Uuid,
    partitions: i32,
    configs: BTreeMap<String, String>,
}

pub struct TopicRegistry {
    dir: PathBuf,
    defaults: LogConfig,
    topics: RwLock<BTreeMap<String, Arc<Topic>>>,
    /// Serializes topic creation and deletion.
    changes: Mutex<()>,
    /// Why the last creation or deletion could not be written. The next one that is clears it.
    write_error: Mutex<Option<String>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CreateError {
    AlreadyExists,
    InvalidName(String),
    InvalidPartitions,
    InvalidConfig(String),
}

impl TopicRegistry {
    pub fn open(dir: &Path, defaults: LogConfig) -> Result<Self> {
        let path = dir.join("topics.json");
        let stored: Vec<StoredTopic> = match std::fs::read(&path) {
            Ok(data) => serde_json::from_slice(&data).context("decode topics.json")?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e.into()),
        };
        let mut topics = BTreeMap::new();
        for t in stored {
            let config = log_config(&defaults, &t.configs).map_err(anyhow::Error::msg)?;
            let mut partitions = Vec::with_capacity(t.partitions as usize);
            for p in 0..t.partitions {
                partitions.push(Arc::new(Partition::open(
                    &partition_dir(dir, &t.name, p),
                    config.clone(),
                )?));
            }
            tracing::info!(topic = %t.name, partitions = t.partitions, "loaded topic");
            topics.insert(
                t.name.clone(),
                Arc::new(Topic {
                    name: t.name,
                    id: t.id,
                    partitions,
                    configs: t.configs,
                }),
            );
        }
        Ok(TopicRegistry {
            dir: dir.to_path_buf(),
            defaults,
            topics: RwLock::new(topics),
            changes: Mutex::new(()),
            write_error: Mutex::new(None),
        })
    }

    pub fn get(&self, name: &str) -> Option<Arc<Topic>> {
        self.topics.read().unwrap().get(name).cloned()
    }

    /// The ID of the topic that has this name now.
    pub fn id(&self, name: &str) -> Option<Uuid> {
        self.get(name).map(|t| t.id)
    }

    pub fn get_by_id(&self, id: Uuid) -> Option<Arc<Topic>> {
        self.topics.read().unwrap().values().find(|t| t.id == id).cloned()
    }

    pub fn all(&self) -> Vec<Arc<Topic>> {
        self.topics.read().unwrap().values().cloned().collect()
    }

    pub fn partition(&self, topic: &str, partition: i32) -> Option<Arc<Partition>> {
        let t = self.get(topic)?;
        usize::try_from(partition)
            .ok()
            .and_then(|p| t.partitions.get(p).cloned())
    }

    /// Check a create request without creating anything.
    pub fn validate(&self, name: &str, partitions: i32, configs: &BTreeMap<String, String>) -> Result<(), CreateError> {
        validate_name(name).map_err(CreateError::InvalidName)?;
        if partitions < 1 {
            return Err(CreateError::InvalidPartitions);
        }
        log_config(&self.defaults, configs).map_err(CreateError::InvalidConfig)?;
        if self.get(name).is_some() {
            return Err(CreateError::AlreadyExists);
        }
        Ok(())
    }

    /// The I/O error that made the last topic creation or deletion fail, if it did.
    pub fn write_error(&self) -> Option<String> {
        self.write_error.lock().unwrap().clone()
    }

    /// Create a topic. Blocking: it creates directories and syncs files.
    pub fn create(
        &self,
        name: &str,
        partitions: i32,
        configs: BTreeMap<String, String>,
    ) -> Result<Result<Arc<Topic>, CreateError>> {
        let _guard = self.changes.lock().unwrap();
        let result = self.try_create(name, partitions, configs);
        match &result {
            Ok(Ok(_)) => *self.write_error.lock().unwrap() = None,
            Ok(Err(_)) => {} // Refused, so nothing was written.
            Err(e) => *self.write_error.lock().unwrap() = Some(format!("{e:#}")),
        }
        result
    }

    /// The caller holds `changes`.
    fn try_create(
        &self,
        name: &str,
        partitions: i32,
        configs: BTreeMap<String, String>,
    ) -> Result<Result<Arc<Topic>, CreateError>> {
        if let Err(e) = self.validate(name, partitions, &configs) {
            return Ok(Err(e));
        }
        let config = log_config(&self.defaults, &configs).map_err(anyhow::Error::msg)?;
        let mut logs = Vec::with_capacity(partitions as usize);
        for p in 0..partitions {
            let dir = partition_dir(&self.dir, name, p);
            // A directory left behind by an interrupted delete belongs to no topic.
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
            logs.push(Arc::new(Partition::open(&dir, config.clone())?));
        }
        let topic = Arc::new(Topic {
            name: name.to_string(),
            id: Uuid::new_v4(),
            partitions: logs,
            configs,
        });
        let mut next = self.topics.read().unwrap().clone();
        next.insert(name.to_string(), topic.clone());
        self.persist(&next)?;
        *self.topics.write().unwrap() = next;
        tracing::info!(topic = name, partitions, "created topic");
        Ok(Ok(topic))
    }

    /// Delete a topic and its data. Returns the topic, or `None` if it did not exist.
    /// Blocking.
    pub fn delete(&self, name: &str) -> Result<Option<Arc<Topic>>> {
        let _guard = self.changes.lock().unwrap();
        let result = self.try_delete(name);
        match &result {
            Ok(Some(_)) => *self.write_error.lock().unwrap() = None,
            Ok(None) => {} // No such topic, so nothing was written.
            Err(e) => *self.write_error.lock().unwrap() = Some(format!("{e:#}")),
        }
        result
    }

    /// The caller holds `changes`.
    fn try_delete(&self, name: &str) -> Result<Option<Arc<Topic>>> {
        let mut next = self.topics.read().unwrap().clone();
        let Some(topic) = next.remove(name) else {
            return Ok(None);
        };
        self.persist(&next)?;
        *self.topics.write().unwrap() = next;
        // Close each log under its lock first: a produce still holding the old
        // partition must fail, not write into a recreated topic's directory.
        // Close them all before removing files, which can fail part way.
        for partition in &topic.partitions {
            partition.log.lock().unwrap().close();
        }
        for p in 0..topic.partitions.len() {
            let dir = partition_dir(&self.dir, name, p as i32);
            if dir.exists() {
                std::fs::remove_dir_all(&dir)?;
            }
        }
        tracing::info!(topic = name, "deleted topic");
        Ok(Some(topic))
    }

    fn persist(&self, topics: &BTreeMap<String, Arc<Topic>>) -> Result<()> {
        let stored: Vec<StoredTopic> = topics
            .values()
            .map(|t| StoredTopic {
                name: t.name.clone(),
                id: t.id,
                partitions: t.partitions.len() as i32,
                configs: t.configs.clone(),
            })
            .collect();
        write_atomically(&self.dir.join("topics.json"), &serde_json::to_vec_pretty(&stored)?)
    }
}

fn partition_dir(dir: &Path, topic: &str, partition: i32) -> PathBuf {
    dir.join(format!("{topic}-{partition}"))
}

/// Kafka's topic name rules.
pub fn validate_name(name: &str) -> Result<(), String> {
    if name.is_empty() || name.len() > 249 {
        return Err("topic names must be 1 to 249 characters".into());
    }
    if name == "." || name == ".." {
        return Err("topic name cannot be '.' or '..'".into());
    }
    if !name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err("topic names may only contain ASCII letters, digits, '.', '_' and '-'".into());
    }
    Ok(())
}

/// Combine broker defaults with a topic's settings.
pub fn log_config(defaults: &LogConfig, configs: &BTreeMap<String, String>) -> Result<LogConfig, String> {
    let mut c = defaults.clone();
    for (key, value) in configs {
        let int = || {
            value
                .parse::<i64>()
                .map_err(|_| format!("{key} must be an integer, got '{value}'"))
        };
        match key.as_str() {
            "cleanup.policy" => (c.compact, c.delete) = cleanup_policy(value)?,
            "delete.retention.ms" => c.delete_retention_ms = at_least(key, value, 0)?,
            "min.compaction.lag.ms" => c.min_compaction_lag_ms = at_least(key, value, 0)?,
            "max.compaction.lag.ms" => c.max_compaction_lag_ms = at_least(key, value, 1)?,
            "min.cleanable.dirty.ratio" => c.min_cleanable_dirty_ratio = ratio(key, value)?,
            "retention.ms" => c.retention_ms = int()?,
            "retention.bytes" => c.retention_bytes = int()?,
            "segment.ms" => c.segment_ms = positive(key, int()?)?,
            "segment.bytes" => c.segment_bytes = positive(key, int()?)? as u64,
            "max.message.bytes" => c.max_message_bytes = positive(key, int()?)? as usize,
            _ => return Err(format!("topic config '{key}' is not supported")),
        }
    }
    let (min, max) = (c.min_compaction_lag_ms, c.max_compaction_lag_ms);
    if min > max {
        return Err(format!(
            "conflict topic config setting min.compaction.lag.ms ({min}) > max.compaction.lag.ms ({max})"
        ));
    }
    Ok(c)
}

// The settings that compaction brought are read as Apache Kafka reads them, and refused
// with its messages.

/// What Java's `String.trim` takes away.
fn trim(value: &str) -> &str {
    value.trim_matches(|c| c <= ' ')
}

fn invalid(key: &str, value: impl std::fmt::Display, why: impl std::fmt::Display) -> String {
    format!("Invalid value {value} for configuration {key}: {why}")
}

/// Whether the policy compacts, and whether it deletes.
fn cleanup_policy(value: &str) -> Result<(bool, bool), String> {
    let (mut compact, mut delete) = (false, false);
    let list = trim(value);
    if list.is_empty() {
        return Ok((compact, delete));
    }
    let names: Vec<&str> = list.split(',').map(trim).collect();
    if names.contains(&"") {
        return Err("Configuration 'cleanup.policy' values must not be empty.".into());
    }
    for name in names {
        match name {
            "compact" => compact = true,
            "delete" => delete = true,
            _ => {
                return Err(invalid(
                    "cleanup.policy",
                    name,
                    "String must be one of: compact, delete",
                ));
            }
        }
    }
    Ok((compact, delete))
}

fn at_least(key: &str, value: &str, least: i64) -> Result<i64, String> {
    let n: i64 = trim(value)
        .parse()
        .map_err(|_| invalid(key, value, "Not a number of type LONG"))?;
    if n < least {
        return Err(invalid(key, n, format!("Value must be at least {least}")));
    }
    Ok(n)
}

/// Java's hexadecimal form, such as "-0x1.8p1": the binary exponent must be there.
fn hexadecimal(number: &str) -> Option<f64> {
    let (sign, unsigned) = match number.strip_prefix('-') {
        Some(unsigned) => (-1.0, unsigned),
        None => (1.0, number.strip_prefix('+').unwrap_or(number)),
    };
    let (mantissa, exponent) = unsigned.get(2..)?.split_once(['p', 'P'])?;
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let mut digits = whole.chars().chain(fraction.chars()).peekable();
    digits.peek()?;
    let all = digits.try_fold(0.0, |n, c| Some(n * 16.0 + f64::from(c.to_digit(16)?)))?;
    // Any number of digits, and far beyond any double's exponent either way.
    let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let exponent = exponent.parse::<f64>().ok()?.clamp(-1e5, 1e5) as i32;
    if all == 0.0 {
        // Not NaN, which zero times an endless power would be.
        return Some(sign * all);
    }
    Some(sign * all * 2f64.powi(exponent - 4 * i32::try_from(fraction.len()).ok()?))
}

/// A number from 0 to 1. Like Java, it takes "NaN", which is in no range and passes
/// both limits, a number that ends in "d" or "f", and one written in hexadecimal.
fn ratio(key: &str, value: &str) -> Result<f64, String> {
    let text = trim(value);
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let parsed = if matches!(unsigned, "NaN" | "Infinity") {
        text.parse().ok()
    } else {
        let number = text.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(text);
        let decimal = |b: u8| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-');
        match unsigned.strip_prefix("0x").or_else(|| unsigned.strip_prefix("0X")) {
            Some(_) => hexadecimal(number),
            None => number.bytes().all(decimal).then(|| number.parse().ok()).flatten(),
        }
    };
    let n: f64 = parsed.ok_or_else(|| invalid(key, value, "Not a number of type DOUBLE"))?;
    // Java prints a whole number with ".0", as Rust's debug format does.
    let printed = || {
        if n.is_infinite() {
            format!("{}Infinity", if n < 0.0 { "-" } else { "" })
        } else {
            format!("{n:?}")
        }
    };
    if n < 0.0 {
        return Err(invalid(key, printed(), "Value must be at least 0"));
    }
    if n > 1.0 {
        return Err(invalid(key, printed(), "Value must be no more than 1"));
    }
    Ok(n)
}

fn positive(key: &str, v: i64) -> Result<i64, String> {
    if v > 0 {
        Ok(v)
    } else {
        Err(format!("{key} must be positive"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{self, test_support::batch};

    #[test]
    fn deleted_partitions_refuse_late_writes_and_recreation_starts_empty() {
        let dir = tempfile::tempdir().unwrap();
        let registry = TopicRegistry::open(dir.path(), LogConfig::default()).unwrap();
        let topic = registry.create("t", 1, BTreeMap::new()).unwrap().unwrap();
        let old = topic.partitions[0].clone();
        let records = batch(1, 0, -1, -1, -1);
        let batches = batch::split_and_validate(&records).unwrap();
        old.log.lock().unwrap().append(&records, &batches).unwrap();

        assert!(registry.delete("t").unwrap().is_some());
        // A produce that looked the partition up before the delete now fails.
        assert!(old.log.lock().unwrap().append(&records, &batches).is_err());

        let recreated = registry.create("t", 1, BTreeMap::new()).unwrap().unwrap();
        assert_eq!(recreated.partitions[0].log.lock().unwrap().log_end_offset(), 0);
        drop(registry);
        let reopened = TopicRegistry::open(dir.path(), LogConfig::default()).unwrap();
        assert_eq!(
            reopened.partition("t", 0).unwrap().log.lock().unwrap().log_end_offset(),
            0
        );
    }

    #[test]
    fn a_delete_that_fails_part_way_still_closes_every_partition() {
        let dir = tempfile::tempdir().unwrap();
        let registry = TopicRegistry::open(dir.path(), LogConfig::default()).unwrap();
        let topic = registry.create("t", 2, BTreeMap::new()).unwrap().unwrap();
        // A file in place of the first partition's directory cannot be removed as one.
        std::fs::remove_dir_all(dir.path().join("t-0")).unwrap();
        std::fs::write(dir.path().join("t-0"), b"").unwrap();
        assert!(registry.delete("t").is_err());
        assert!(registry.write_error().is_some());
        let records = batch(1, 0, -1, -1, -1);
        let batches = batch::split_and_validate(&records).unwrap();
        assert!(
            topic.partitions[1]
                .log
                .lock()
                .unwrap()
                .append(&records, &batches)
                .is_err()
        );
    }

    #[test]
    fn rejects_unsupported_settings_and_bad_names() {
        let dir = tempfile::tempdir().unwrap();
        let registry = TopicRegistry::open(dir.path(), LogConfig::default()).unwrap();
        let unknown = BTreeMap::from([("min.insync.replicas".to_string(), "2".to_string())]);
        assert!(matches!(
            registry.create("u", 1, unknown),
            Ok(Err(CreateError::InvalidConfig(_)))
        ));
        assert!(matches!(
            registry.create("bad/name", 1, BTreeMap::new()),
            Ok(Err(CreateError::InvalidName(_)))
        ));
        assert!(matches!(
            registry.create("zero", 0, BTreeMap::new()),
            Ok(Err(CreateError::InvalidPartitions))
        ));
    }
}
