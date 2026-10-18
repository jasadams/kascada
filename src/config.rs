//! Typed, checked configuration for the bounded execution foundation.
//! These are planning limits, not evidence of RSS or encoded command feasibility.
use crate::resources::{Capacity, Pool};
use std::{error::Error, fmt};
pub const MIB: u64 = 1024 * 1024;
const KIB: u64 = 1024;

#[derive(Clone, Debug)]
pub struct BrokerConfig {
    pub memory_limit_bytes: u64,
    pub runtime_reserve_bytes: u64,
    pub kernel_cache_headroom_bytes: u64,
    pub shards: u64,
    pub file_helpers_per_shard: u64,
    pub cpu_workers: u64,
    pub pools: [Capacity; 8],
    pub limits: Limits,
    pub disk: DiskLimits,
    pub topic: TopicDefaults,
}
#[derive(Clone, Debug)]
pub struct Limits {
    pub connections: u64,
    pub requests: u64,
    pub requests_per_connection: u64,
    pub topics: u64,
    pub partitions: u64,
    pub operations: u64,
    pub partition_operations: u64,
    pub partition_bytes: u64,
    pub frame_bytes: u64,
    pub native_batch_bytes: u64,
    pub expanded_batch_bytes: u64,
    /// Configured allowance for framing, completion, publication and terminal plans.
    /// Real encoded registries must prove they fit; this is not a wire-size claim.
    pub terminal_reserve_bytes: u64,
    pub validation_jobs: u64,
    pub validation_jobs_per_shard: u64,
    pub file_jobs: u64,
    pub file_jobs_per_shard: u64,
    pub sync_jobs_per_shard: u64,
    pub records_per_batch: u64,
    pub cooperative_bytes: u64,
    pub cooperative_records: u64,
    pub response_bytes: u64,
    /// Entire read, assembled response and completion envelope.
    pub fetch_operation_bytes: u64,
    pub cached_file_handles: u64,
    pub file_descriptors: u64,
    /// Planning allowance for ring/helper/parent descriptors; qualify actual use.
    pub reserved_file_descriptors: u64,
    pub producers: u64,
    pub producers_per_partition: u64,
    pub groups: u64,
    pub transactions: u64,
    pub transaction_members: u64,
    pub members: u64,
    pub members_per_group: u64,
    pub offsets: u64,
    pub offset_metadata_bytes: u64,
    pub fetch_sessions: u64,
    pub partitions_per_session: u64,
    pub fetch_waits: u64,
    pub fetch_idle_ms: u64,
    pub retained_topic_identities: u64,
    pub lifecycle_intents: u64,
    pub epochs: u64,
    pub epochs_per_partition: u64,
    pub internal_command_bytes: u64,
    pub catalog_views: u64,
    pub catalog_view_bytes: u64,
    pub sql_cache_bytes: u64,
    pub catalog_commands: u64,
    pub catalog_command_result_bytes: u64,
    pub catalog_publication_bytes: u64,
    pub snapshot_jobs: u64,
    pub snapshot_staging_bytes: u64,
    pub checkpoint_bytes: u64,
    pub group_hold_us: u64,
    pub group_bytes: u64,
    pub group_frames: u64,
}
#[derive(Clone, Debug)]
pub struct DiskLimits {
    pub total_bytes: u64,
    pub log_bytes: u64,
    pub catalog_journal_bytes: u64,
    pub checkpoint_bytes: u64,
    pub index_bytes: u64,
    pub temporary_bytes: u64,
    pub emergency_bytes: u64,
    pub filesystem_headroom_bytes: u64,
    pub physical_objects: u64,
    /// Objects reserved exclusively for publication/recovery, never ordinary append.
    pub emergency_objects: u64,
}
impl DiskLimits {
    /// Safe for arbitrary mutable configuration; validated profiles cannot overflow.
    pub fn ordinary_bytes(&self) -> Option<u64> {
        [
            self.log_bytes,
            self.catalog_journal_bytes,
            self.checkpoint_bytes,
            self.index_bytes,
            self.temporary_bytes,
        ]
        .into_iter()
        .try_fold(0u64, u64::checked_add)
    }
}
#[derive(Clone, Debug)]
pub struct TopicDefaults {
    pub replication_factor: u64,
    pub partitions: u64,
    pub max_message_bytes: u64,
    pub retention_ms: i64,
    /// None is Kafka -1; it does not disable the global physical disk cap.
    pub retention_bytes: Option<u64>,
    pub segment_bytes: u64,
    pub segment_ms: u64,
    pub producer_expiration_ms: u64,
    pub offset_retention_ms: u64,
}
#[derive(Clone, Debug)]
pub struct ValidatedConfig {
    raw: BrokerConfig,
}
impl ValidatedConfig {
    pub fn raw(&self) -> &BrokerConfig {
        &self.raw
    }
    pub fn pool_capacity(&self, pool: Pool) -> Capacity {
        self.raw.pools[pool.index()]
    }
    pub fn partition_capacity(&self) -> Capacity {
        Capacity::new(
            self.raw.limits.partition_bytes,
            self.raw.limits.partition_operations,
        )
    }
    pub fn disk_limits(&self) -> &DiskLimits {
        &self.raw.disk
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigError {
    message: String,
}
impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl Error for ConfigError {}
fn require(ok: bool, message: impl Into<String>) -> Result<(), ConfigError> {
    if ok {
        Ok(())
    } else {
        Err(ConfigError {
            message: message.into(),
        })
    }
}
fn positive(name: &str, value: u64) -> Result<(), ConfigError> {
    require(value > 0, format!("{name} must be positive"))
}
fn fits(name: &str, value: u64, limit_name: &str, limit: u64) -> Result<(), ConfigError> {
    require(
        value <= limit,
        format!("{name} ({value}) exceeds {limit_name} ({limit})"),
    )
}
fn sum(name: &str, values: &[u64]) -> Result<u64, ConfigError> {
    values.iter().try_fold(0u64, |a, b| {
        a.checked_add(*b).ok_or_else(|| ConfigError {
            message: format!("{name} arithmetic overflow"),
        })
    })
}
fn product(name: &str, a: u64, b: u64) -> Result<u64, ConfigError> {
    a.checked_mul(b).ok_or_else(|| ConfigError {
        message: format!("{name} arithmetic overflow"),
    })
}
impl Default for BrokerConfig {
    fn default() -> Self {
        let mut pools = [Capacity::ZERO; 8];
        for (pool, bytes, items) in [
            (Pool::Ingress, 32, 256),
            (Pool::Native, 64, 256),
            (Pool::Validation, 64, 4),
            (Pool::Response, 48, 256),
            (Pool::Producer, 32, 16384),
            (Pool::Coordinator, 32, 65536),
            (Pool::Catalog, 32, 1024),
            (Pool::Checkpoint, 32, 65536),
        ] {
            pools[pool.index()] = Capacity::new(bytes * MIB, items);
        }
        Self {
            memory_limit_bytes: 1024 * MIB,
            runtime_reserve_bytes: 48 * MIB,
            kernel_cache_headroom_bytes: 256 * MIB,
            shards: 1,
            file_helpers_per_shard: 1,
            cpu_workers: 1,
            pools,
            limits: Limits {
                connections: 128,
                requests: 256,
                requests_per_connection: 4,
                topics: 64,
                partitions: 128,
                operations: 256,
                partition_operations: 32,
                partition_bytes: 4 * MIB,
                frame_bytes: 16 * MIB,
                native_batch_bytes: MIB,
                expanded_batch_bytes: 16 * MIB,
                terminal_reserve_bytes: 64 * KIB,
                validation_jobs: 4,
                validation_jobs_per_shard: 2,
                file_jobs: 16,
                file_jobs_per_shard: 8,
                sync_jobs_per_shard: 2,
                records_per_batch: 65536,
                cooperative_bytes: 64 * KIB,
                cooperative_records: 256,
                response_bytes: 8 * MIB,
                fetch_operation_bytes: 16 * MIB,
                cached_file_handles: 256,
                file_descriptors: 512,
                reserved_file_descriptors: 128,
                producers: 16384,
                producers_per_partition: 4096,
                groups: 64,
                transactions: 64,
                transaction_members: 8192,
                members: 1024,
                members_per_group: 64,
                offsets: 65536,
                offset_metadata_bytes: 4 * KIB,
                fetch_sessions: 128,
                partitions_per_session: 128,
                fetch_waits: 256,
                fetch_idle_ms: 60000,
                retained_topic_identities: 1024,
                lifecycle_intents: 128,
                epochs: 65536,
                epochs_per_partition: 4096,
                internal_command_bytes: MIB,
                catalog_views: 4,
                catalog_view_bytes: 4 * MIB,
                sql_cache_bytes: 4 * MIB,
                catalog_commands: 8,
                catalog_command_result_bytes: 8 * MIB,
                catalog_publication_bytes: 4 * MIB,
                snapshot_jobs: 2,
                snapshot_staging_bytes: 16 * MIB,
                checkpoint_bytes: 32 * MIB,
                group_hold_us: 1000,
                group_bytes: 256 * KIB,
                group_frames: 32,
            },
            disk: DiskLimits {
                total_bytes: 1024 * MIB,
                log_bytes: 512 * MIB,
                catalog_journal_bytes: 32 * MIB,
                checkpoint_bytes: 128 * MIB,
                index_bytes: 32 * MIB,
                temporary_bytes: 64 * MIB,
                emergency_bytes: 128 * MIB,
                filesystem_headroom_bytes: 128 * MIB,
                physical_objects: 512,
                emergency_objects: 64,
            },
            topic: TopicDefaults {
                replication_factor: 1,
                partitions: 1,
                max_message_bytes: MIB,
                retention_ms: 604800000,
                retention_bytes: None,
                segment_bytes: 16 * MIB,
                segment_ms: 3600000,
                producer_expiration_ms: 604800000,
                offset_retention_ms: 604800000,
            },
        }
    }
}
impl BrokerConfig {
    pub fn validate(self) -> Result<ValidatedConfig, ConfigError> {
        require(
            matches!(self.memory_limit_bytes, x if x == 768*MIB || x == 1024*MIB),
            "memory_limit_bytes must select the reviewed 768MiB or 1024MiB profile",
        )?;
        require(
            (1..=2).contains(&self.shards),
            "shards must be one or two in this profile",
        )?;
        require(
            self.file_helpers_per_shard == 1,
            "file_helpers_per_shard must be one",
        )?;
        require(self.cpu_workers == 1, "cpu_workers must be one globally")?;
        require(
            self.runtime_reserve_bytes >= 48 * MIB,
            "runtime_reserve_bytes must retain at least the reviewed 48MiB planning reserve",
        )?;
        require(
            self.kernel_cache_headroom_bytes >= 256 * MIB,
            "kernel_cache_headroom_bytes must retain at least the reviewed 256MiB planning headroom",
        )?;
        let mut memory = Vec::with_capacity(10);
        for pool in Pool::ALL {
            let c = self.pools[pool.index()];
            positive(&format!("{pool:?} pool bytes"), c.bytes)?;
            positive(&format!("{pool:?} pool items"), c.items)?;
            memory.push(c.bytes);
        }
        memory.extend([self.runtime_reserve_bytes, self.kernel_cache_headroom_bytes]);
        fits(
            "reserved memory",
            sum("aggregate memory", &memory)?,
            "memory_limit_bytes",
            self.memory_limit_bytes,
        )?;
        self.validate_limits()?;
        self.validate_disk()?;
        self.validate_topic()?;
        Ok(ValidatedConfig { raw: self })
    }
    fn validate_limits(&self) -> Result<(), ConfigError> {
        let l = &self.limits;
        macro_rules! nonzero { ($($field:ident),* $(,)?) => { $(positive(stringify!($field), l.$field)?;)* }; }
        nonzero!(
            connections,
            requests,
            requests_per_connection,
            topics,
            partitions,
            operations,
            partition_operations,
            partition_bytes,
            frame_bytes,
            native_batch_bytes,
            expanded_batch_bytes,
            terminal_reserve_bytes,
            validation_jobs,
            validation_jobs_per_shard,
            file_jobs,
            file_jobs_per_shard,
            sync_jobs_per_shard,
            records_per_batch,
            cooperative_bytes,
            cooperative_records,
            response_bytes,
            fetch_operation_bytes,
            cached_file_handles,
            file_descriptors,
            reserved_file_descriptors,
            producers,
            producers_per_partition,
            groups,
            transactions,
            transaction_members,
            members,
            members_per_group,
            offsets,
            offset_metadata_bytes,
            fetch_sessions,
            partitions_per_session,
            fetch_waits,
            fetch_idle_ms,
            retained_topic_identities,
            lifecycle_intents,
            epochs,
            epochs_per_partition,
            internal_command_bytes,
            catalog_views,
            catalog_view_bytes,
            sql_cache_bytes,
            catalog_commands,
            catalog_command_result_bytes,
            catalog_publication_bytes,
            snapshot_jobs,
            snapshot_staging_bytes,
            checkpoint_bytes,
            group_bytes,
            group_frames
        );
        macro_rules! local {
            ($a:ident,$b:ident) => {
                fits(stringify!($a), l.$a, stringify!($b), l.$b)?
            };
        }
        local!(requests_per_connection, requests);
        local!(partition_operations, operations);
        local!(validation_jobs_per_shard, validation_jobs);
        local!(file_jobs_per_shard, file_jobs);
        local!(sync_jobs_per_shard, file_jobs_per_shard);
        local!(sync_jobs_per_shard, partitions);
        local!(producers_per_partition, producers);
        local!(members_per_group, members);
        local!(partitions_per_session, partitions);
        local!(epochs_per_partition, epochs);
        local!(group_frames, partition_operations);
        local!(native_batch_bytes, frame_bytes);
        local!(internal_command_bytes, native_batch_bytes);
        local!(response_bytes, fetch_operation_bytes);
        local!(cooperative_bytes, expanded_batch_bytes);
        local!(cooperative_records, records_per_batch);
        local!(offset_metadata_bytes, internal_command_bytes);
        local!(catalog_view_bytes, catalog_publication_bytes);
        fits(
            "owner sync jobs",
            product("owner sync jobs", self.shards, l.sync_jobs_per_shard)?,
            "file_jobs",
            l.file_jobs,
        )?;
        fits(
            "descriptor plan",
            sum(
                "descriptor plan",
                &[
                    l.connections,
                    l.cached_file_handles,
                    l.reserved_file_descriptors,
                ],
            )?,
            "file_descriptors",
            l.file_descriptors,
        )?;
        for (name, count, pool) in [
            ("requests", l.requests, Pool::Ingress),
            ("operations", l.operations, Pool::Native),
            ("validation_jobs", l.validation_jobs, Pool::Validation),
            ("requests", l.requests, Pool::Response),
            ("fetch_waits", l.fetch_waits, Pool::Response),
            ("fetch_sessions", l.fetch_sessions, Pool::Response),
            ("producers", l.producers, Pool::Producer),
            ("groups", l.groups, Pool::Coordinator),
            ("transactions", l.transactions, Pool::Coordinator),
            (
                "transaction_members",
                l.transaction_members,
                Pool::Coordinator,
            ),
            ("members", l.members, Pool::Coordinator),
            ("offsets", l.offsets, Pool::Coordinator),
            ("catalog_views", l.catalog_views, Pool::Catalog),
            ("catalog_commands", l.catalog_commands, Pool::Catalog),
            (
                "retained_topic_identities",
                l.retained_topic_identities,
                Pool::Catalog,
            ),
            ("lifecycle_intents", l.lifecycle_intents, Pool::Catalog),
            ("topics", l.topics, Pool::Catalog),
            ("partitions", l.partitions, Pool::Catalog),
            ("epochs", l.epochs, Pool::Checkpoint),
            ("snapshot_jobs", l.snapshot_jobs, Pool::Checkpoint),
        ] {
            fits(
                name,
                count,
                &format!("{pool:?} pool items"),
                self.pools[pool.index()].items,
            )?;
        }
        for (name, bytes, pool) in [
            ("frame_bytes", l.frame_bytes, Pool::Ingress),
            ("partition_bytes", l.partition_bytes, Pool::Native),
            (
                "expanded_batch_bytes",
                l.expanded_batch_bytes,
                Pool::Validation,
            ),
            (
                "fetch_operation_bytes",
                l.fetch_operation_bytes,
                Pool::Response,
            ),
        ] {
            fits(
                name,
                bytes,
                &format!("{pool:?} pool bytes"),
                self.pools[pool.index()].bytes,
            )?;
        }
        fits(
            "owned buffer representation",
            std::mem::size_of::<crate::buffer::OwnedBuffer>() as u64,
            "terminal_reserve_bytes",
            l.terminal_reserve_bytes,
        )?;
        fits(
            "task/control terminal envelope",
            crate::runtime::TASK_TERMINAL_MIN_BYTES,
            "terminal_reserve_bytes",
            l.terminal_reserve_bytes,
        )?;
        // Standalone allocations need room for their owned representation and
        // parser/validation terminal plan, not merely the encoded payload.
        for (name, bytes, pool) in [
            ("frame allocation envelope", l.frame_bytes, Pool::Ingress),
            (
                "expanded allocation envelope",
                l.expanded_batch_bytes,
                Pool::Validation,
            ),
        ] {
            fits(
                name,
                sum(name, &[bytes, l.terminal_reserve_bytes])?,
                "pool bytes including retained representation",
                self.pools[pool.index()].bytes,
            )?;
        }
        for (name, value) in [
            ("frame_bytes", l.frame_bytes),
            ("native_batch_bytes", l.native_batch_bytes),
            ("response_bytes", l.response_bytes),
            ("internal_command_bytes", l.internal_command_bytes),
            ("records_per_batch", l.records_per_batch),
            ("topics", l.topics),
            ("partitions", l.partitions),
        ] {
            fits(
                name,
                value,
                "Kafka signed 32-bit wire range",
                i32::MAX as u64,
            )?;
        }
        // Scheduling timestamps may use signed microseconds; zero hold is valid.
        fits(
            "group_hold_us",
            l.group_hold_us,
            "signed microsecond range",
            i64::MAX as u64,
        )?;
        let native = sum(
            "native terminal envelope",
            &[
                l.native_batch_bytes.max(l.internal_command_bytes),
                l.terminal_reserve_bytes,
            ],
        )?;
        fits(
            "native terminal envelope",
            native,
            "partition_bytes",
            l.partition_bytes,
        )?;
        fits(
            "group terminal envelope",
            sum(
                "group terminal envelope",
                &[l.group_bytes, l.terminal_reserve_bytes],
            )?,
            "partition_bytes",
            l.partition_bytes,
        )?;
        fits(
            "progress response envelope",
            native,
            "response_bytes",
            l.response_bytes,
        )?;
        fits(
            "Fetch read/response/terminal envelope",
            sum(
                "Fetch envelope",
                &[
                    l.native_batch_bytes,
                    l.response_bytes,
                    l.terminal_reserve_bytes,
                ],
            )?,
            "fetch_operation_bytes",
            l.fetch_operation_bytes,
        )?;
        let catalog = sum(
            "catalog envelope",
            &[
                product("catalog views", l.catalog_views, l.catalog_view_bytes)?,
                l.sql_cache_bytes,
                l.catalog_command_result_bytes,
                l.catalog_publication_bytes,
            ],
        )?;
        fits(
            "catalog envelope",
            catalog,
            "Catalog pool bytes",
            self.pools[Pool::Catalog.index()].bytes,
        )?;
        fits(
            "snapshot staging",
            product(
                "snapshot staging",
                l.snapshot_jobs,
                l.snapshot_staging_bytes,
            )?,
            "Checkpoint pool bytes",
            self.pools[Pool::Checkpoint.index()].bytes,
        )?;
        Ok(())
    }
    fn validate_disk(&self) -> Result<(), ConfigError> {
        let d = &self.disk;
        for (name, value) in [
            ("total_bytes", d.total_bytes),
            ("log_bytes", d.log_bytes),
            ("catalog_journal_bytes", d.catalog_journal_bytes),
            ("checkpoint_bytes", d.checkpoint_bytes),
            ("index_bytes", d.index_bytes),
            ("temporary_bytes", d.temporary_bytes),
            ("emergency_bytes", d.emergency_bytes),
            ("filesystem_headroom_bytes", d.filesystem_headroom_bytes),
            ("physical_objects", d.physical_objects),
        ] {
            positive(name, value)?;
        }
        positive("emergency_objects", d.emergency_objects)?;
        require(
            d.emergency_objects < d.physical_objects,
            "emergency_objects must leave at least one ordinary physical object",
        )?;
        fits(
            "snapshot publication objects",
            self.limits.snapshot_jobs,
            "emergency_objects",
            d.emergency_objects,
        )?;
        let ordinary = d.ordinary_bytes().ok_or_else(|| ConfigError {
            message: "ordinary disk arithmetic overflow".into(),
        })?;
        fits(
            "disk categories plus unspendable headroom",
            sum(
                "aggregate disk",
                &[ordinary, d.emergency_bytes, d.filesystem_headroom_bytes],
            )?,
            "total_bytes",
            d.total_bytes,
        )?;
        fits(
            "checkpoint object",
            self.limits.checkpoint_bytes,
            "checkpoint disk",
            d.checkpoint_bytes,
        )?;
        fits(
            "checkpoint replacement pair",
            product("checkpoint replacement", 2, self.limits.checkpoint_bytes)?,
            "temporary disk",
            d.temporary_bytes,
        )?;
        fits(
            "checkpoint/publication/terminal emergency envelope",
            sum(
                "emergency envelope",
                &[
                    self.limits.checkpoint_bytes,
                    self.limits.catalog_publication_bytes,
                    self.limits.terminal_reserve_bytes,
                ],
            )?,
            "emergency disk",
            d.emergency_bytes,
        )?;
        Ok(())
    }
    fn validate_topic(&self) -> Result<(), ConfigError> {
        let t = &self.topic;
        require(
            t.replication_factor == 1,
            "replication_factor must be one; replication is unsupported",
        )?;
        positive("default partitions", t.partitions)?;
        fits(
            "default partitions",
            t.partitions,
            "partitions",
            self.limits.partitions,
        )?;
        positive("max_message_bytes", t.max_message_bytes)?;
        fits(
            "max_message_bytes",
            t.max_message_bytes,
            "native_batch_bytes",
            self.limits.native_batch_bytes,
        )?;
        positive("segment_bytes", t.segment_bytes)?;
        fits(
            "segment overshoot/terminal envelope",
            sum(
                "segment envelope",
                &[
                    t.segment_bytes,
                    self.limits.native_batch_bytes.max(self.limits.group_bytes),
                    self.limits.terminal_reserve_bytes,
                ],
            )?,
            "log disk",
            self.disk.log_bytes,
        )?;
        for (name, value) in [
            ("segment_ms", t.segment_ms),
            ("producer_expiration_ms", t.producer_expiration_ms),
            ("offset_retention_ms", t.offset_retention_ms),
            ("fetch_idle_ms", self.limits.fetch_idle_ms),
        ] {
            positive(name, value)?;
            fits(name, value, "Kafka signed duration range", i64::MAX as u64)?;
        }
        require(
            t.retention_ms >= -1,
            "retention_ms must be -1 (unlimited), zero, or a positive duration",
        )?;
        if let Some(bytes) = t.retention_bytes {
            fits(
                "retention_bytes",
                bytes,
                "Kafka signed range",
                i64::MAX as u64,
            )?;
        }
        Ok(())
    }
}

/// Bounded line-oriented deployment input for the local provisioning command.
/// Topic IDs, operations, layout and supported config are explicit; no topic
/// name or broker identity is allocated from application-specific defaults.
pub fn parse_startup(
    text: &str,
    config: &ValidatedConfig,
    boot_operation: [u8; 16],
) -> Result<crate::bootstrap::Definition, crate::runtime::WorkerError> {
    use crate::{
        bootstrap::{Definition, Listener},
        catalog::{CatalogIdentity, OpenMode, TopicConfig, TopicDefinition},
        identity::{BrokerUuid, ClusterId, DirectoryId, TopicId},
        runtime::WorkerError,
    };
    fn bad() -> WorkerError {
        WorkerError("invalid startup definition; see docs/design/broker-bootstrap.md".into())
    }
    fn number<T: std::str::FromStr>(s: &str) -> Result<T, WorkerError> {
        s.parse().map_err(|_| bad())
    }
    fn id(s: &str) -> Result<u128, WorkerError> {
        if s.len() != 32 {
            return Err(bad());
        }
        u128::from_str_radix(s, 16).map_err(|_| bad())
    }
    if text.len() > 65536 {
        return Err(bad());
    }
    let mut mode = None;
    let mut root = None;
    let mut identity = None;
    let mut internal = None;
    let mut topics = Vec::new();
    let mut listeners = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let words: Vec<&str> = line.split_whitespace().take(11).collect();
        match words.as_slice() {
            ["mode", m] if mode.is_none() => {
                if *m != "format" && *m != "existing" {
                    return Err(bad());
                }
                mode = Some(*m);
            }
            ["root", r] if root.is_none() => root = Some(std::path::PathBuf::from(r)),
            ["identity", cluster, broker, directory, broker_id] if identity.is_none() => {
                identity = Some(CatalogIdentity {
                    cluster: ClusterId::new(id(cluster)?).map_err(|_| bad())?,
                    broker: BrokerUuid::new(id(broker)?).map_err(|_| bad())?,
                    directory: DirectoryId::new(id(directory)?).map_err(|_| bad())?,
                    broker_id: number(broker_id)?,
                })
            }
            ["internal", topic] if internal.is_none() => {
                internal = Some(TopicId::new(id(topic)?).map_err(|_| bad())?)
            }
            [
                "topic",
                name,
                topic,
                operation,
                partitions,
                time,
                max_message,
                segment_bytes,
                segment_ms,
            ] => {
                if topics.len() as u64 >= config.raw().limits.topics {
                    return Err(bad());
                }
                topics.push(TopicDefinition {
                    name: (*name).into(),
                    id: TopicId::new(id(topic)?).map_err(|_| bad())?,
                    operation: id(operation)?.to_be_bytes(),
                    partitions: number(partitions)?,
                    broker_time: number(time)?,
                    config: TopicConfig {
                        max_message_bytes: number(max_message)?,
                        retention_ms: -1,
                        retention_bytes: None,
                        segment_bytes: number(segment_bytes)?,
                        segment_ms: number(segment_ms)?,
                    },
                });
            }
            ["listener", name, bind, host, port] => {
                if listeners.len() == 8 {
                    return Err(bad());
                }
                listeners.push(Listener {
                    name: (*name).into(),
                    bind: number(bind)?,
                    advertised_host: (*host).into(),
                    advertised_port: number(port)?,
                });
            }
            _ => return Err(bad()),
        }
    }
    let identity = identity.ok_or_else(bad)?;
    let internal = internal.ok_or_else(bad)?;
    let internal_topic = topics
        .iter()
        .find(|t| t.id == internal)
        .ok_or_else(bad)?
        .clone();
    let open = match mode.ok_or_else(bad)? {
        "format" => OpenMode::Format {
            identity,
            internal_topic,
        },
        "existing" => OpenMode::Existing { identity },
        _ => return Err(bad()),
    };
    let definition = Definition {
        root: root.ok_or_else(bad)?,
        open,
        topics,
        internal_topic: internal,
        listeners,
        boot_operation,
    };
    definition.validate(config)?;
    Ok(definition)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fails(config: BrokerConfig, text: &str) {
        let error = config.validate().unwrap_err().to_string();
        assert!(error.contains(text), "{error:?} did not contain {text:?}");
    }
    #[test]
    fn reviewed_profiles_and_read_only_accessors() {
        for memory in [768 * MIB, 1024 * MIB] {
            for shards in [1, 2] {
                let config = BrokerConfig {
                    memory_limit_bytes: memory,
                    shards,
                    ..Default::default()
                }
                .validate()
                .unwrap();
                assert_eq!(
                    Pool::ALL
                        .into_iter()
                        .map(|p| config.pool_capacity(p).bytes)
                        .sum::<u64>(),
                    336 * MIB
                );
                assert_eq!(config.partition_capacity(), Capacity::new(4 * MIB, 32));
                assert_eq!(config.disk_limits().ordinary_bytes(), Some(768 * MIB));
                assert_eq!(config.raw().shards, shards);
            }
        }
    }
    #[test]
    fn aggregate_overflow_and_profile_overcommit_are_errors() {
        let mut c = BrokerConfig::default();
        c.pools[0].bytes = u64::MAX;
        fails(c, "overflow");
        let mut c = BrokerConfig::default();
        c.disk.log_bytes = u64::MAX;
        fails(c, "overflow");
        let c = BrokerConfig {
            runtime_reserve_bytes: 800 * MIB,
            ..Default::default()
        };
        fails(c, "reserved memory");
    }
    #[test]
    fn impossible_native_and_fetch_plans_are_rejected() {
        let mut c = BrokerConfig::default();
        c.limits.partition_bytes = MIB;
        fails(c, "native terminal envelope");
        let mut c = BrokerConfig::default();
        c.limits.fetch_operation_bytes = 8 * MIB;
        fails(c, "Fetch read/response/terminal");
        let mut c = BrokerConfig::default();
        c.limits.internal_command_bytes = MIB + 1;
        fails(c, "internal_command_bytes");
    }
    #[test]
    fn snapshots_catalog_and_disk_need_complete_peak_plans() {
        let mut c = BrokerConfig::default();
        c.limits.catalog_views = 5;
        fails(c, "catalog envelope");
        let mut c = BrokerConfig::default();
        c.disk.temporary_bytes = 32 * MIB;
        fails(c, "checkpoint replacement");
        let mut c = BrokerConfig::default();
        c.limits.snapshot_staging_bytes = u64::MAX;
        fails(c, "overflow");
    }
    #[test]
    fn counts_are_independent_from_bytes() {
        let mut c = BrokerConfig::default();
        c.limits.producers_per_partition = 16385;
        fails(c, "producers_per_partition");
        let mut c = BrokerConfig::default();
        c.pools[Pool::Native.index()].items = 255;
        fails(c, "operations");
        let mut c = BrokerConfig::default();
        c.limits.connections = 129;
        fails(c, "descriptor plan");
        let mut c = BrokerConfig::default();
        c.limits.frame_bytes = 33 * MIB;
        fails(c, "frame_bytes");
        let mut c = BrokerConfig::default();
        c.limits.validation_jobs = 0;
        fails(c, "validation_jobs must be positive");
    }
    #[test]
    fn emergency_counts_and_complete_allocations_cannot_be_consumed_by_payloads() {
        let mut c = BrokerConfig::default();
        c.disk.emergency_objects = 0;
        fails(c, "emergency_objects");
        let mut c = BrokerConfig::default();
        c.disk.emergency_objects = 512;
        fails(c, "ordinary physical object");
        let mut c = BrokerConfig::default();
        c.disk.emergency_objects = 1;
        fails(c, "snapshot publication objects");
        let mut c = BrokerConfig::default();
        c.limits.frame_bytes = 32 * MIB;
        fails(c, "frame allocation envelope");
        let mut c = BrokerConfig::default();
        c.limits.expanded_batch_bytes = 64 * MIB;
        fails(c, "expanded allocation envelope");
        let mut c = BrokerConfig::default();
        c.limits.terminal_reserve_bytes = 1;
        fails(c, "owned buffer representation");
        let mut c = BrokerConfig::default();
        c.limits.group_hold_us = u64::MAX;
        fails(c, "group_hold_us");
    }
    #[test]
    fn retention_sentinels_and_planning_reserves_are_explicit() {
        for retention in [-1, 0, 1, i64::MAX] {
            let mut c = BrokerConfig::default();
            c.topic.retention_ms = retention;
            c.validate().unwrap();
        }
        let mut c = BrokerConfig::default();
        c.topic.retention_ms = -2;
        fails(c, "retention_ms");
        fails(
            BrokerConfig {
                runtime_reserve_bytes: 1,
                ..Default::default()
            },
            "48MiB planning reserve",
        );
        fails(
            BrokerConfig {
                kernel_cache_headroom_bytes: 1,
                ..Default::default()
            },
            "256MiB planning headroom",
        );
    }
    #[test]
    fn zero_hold_is_valid_but_unsupported_execution_is_rejected() {
        let mut c = BrokerConfig::default();
        c.limits.group_hold_us = 0;
        c.validate().unwrap();
        let c = BrokerConfig {
            file_helpers_per_shard: 0,
            ..Default::default()
        };
        fails(c, "file_helpers_per_shard");
        let mut c = BrokerConfig::default();
        c.topic.replication_factor = 3;
        fails(c, "replication_factor");
    }
    #[test]
    fn terminal_reserve_covers_fixed_executor_control_for_custom_profiles() {
        let mut c = BrokerConfig::default();
        c.limits.terminal_reserve_bytes = crate::runtime::TASK_TERMINAL_MIN_BYTES - 1;
        fails(c, "task/control terminal envelope");
        let mut c = BrokerConfig::default();
        c.limits.terminal_reserve_bytes = crate::runtime::TASK_TERMINAL_MIN_BYTES;
        c.validate().unwrap();
    }
}
