//! Private single-connection SQL implementation. Only the owned worker calls it.
use super::*;
use crate::{
    codec::envelope::StorageIdentity,
    identity::{ConfigVersion, LeaderEpoch, PartitionId},
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};

const SCHEMA: &str = r#"
CREATE TABLE authority (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), cluster BLOB NOT NULL CHECK(length(cluster)=16),
 broker BLOB NOT NULL CHECK(length(broker)=16), broker_id INTEGER NOT NULL CHECK(broker_id>=0),
 directory BLOB NOT NULL CHECK(length(directory)=16), revision INTEGER NOT NULL CHECK(revision>0),
 incarnation INTEGER NOT NULL CHECK(incarnation>0), bootstrap INTEGER NOT NULL CHECK(bootstrap BETWEEN 0 AND 1),
 internal_topic BLOB NOT NULL CHECK(length(internal_topic)=16), buckets INTEGER NOT NULL CHECK(buckets>0),
 producer_high INTEGER NOT NULL CHECK(producer_high>=-1),
 mapping_version INTEGER NOT NULL CHECK(mapping_version=1),
 producer_expiration INTEGER NOT NULL CHECK(producer_expiration>0),
 offset_retention INTEGER NOT NULL CHECK(offset_retention>0),
 last_broker_time INTEGER NOT NULL CHECK(last_broker_time>=0)
) STRICT;
CREATE TABLE topics (
 id BLOB PRIMARY KEY CHECK(length(id)=16), name TEXT NOT NULL UNIQUE CHECK(length(name) BETWEEN 1 AND 249),
 partitions INTEGER NOT NULL CHECK(partitions>0), max_message INTEGER NOT NULL CHECK(max_message>0),
 retention_ms INTEGER NOT NULL CHECK(retention_ms>=-1), retention_bytes INTEGER CHECK(retention_bytes>0),
 segment_bytes INTEGER NOT NULL CHECK(segment_bytes>=max_message), segment_ms INTEGER NOT NULL CHECK(segment_ms>0),
 operation BLOB NOT NULL UNIQUE REFERENCES operations(operation) DEFERRABLE INITIALLY DEFERRED CHECK(length(operation)=16), created_revision INTEGER NOT NULL CHECK(created_revision>0),
 created_boot INTEGER NOT NULL CHECK(created_boot>0), broker_time INTEGER NOT NULL CHECK(broker_time>=0), active INTEGER NOT NULL CHECK(active BETWEEN 0 AND 1)
) STRICT;
CREATE TABLE partitions (
 topic BLOB NOT NULL REFERENCES topics(id), idx INTEGER NOT NULL CHECK(idx>=0),
 config_revision INTEGER NOT NULL CHECK(config_revision=1), creation_epoch INTEGER NOT NULL CHECK(creation_epoch=0),
 segment_generation INTEGER NOT NULL CHECK(segment_generation=1), checkpoint_generation INTEGER NOT NULL CHECK(checkpoint_generation=2),
 generation_high INTEGER NOT NULL CHECK(generation_high=2), checkpoint_revision INTEGER NOT NULL CHECK(checkpoint_revision=1),
 state_revision INTEGER NOT NULL CHECK(state_revision=1),
 assigned_epoch INTEGER NOT NULL CHECK(assigned_epoch BETWEEN 0 AND 2147483647), ready_boot INTEGER NOT NULL CHECK(ready_boot>=0),
 PRIMARY KEY(topic,idx)
) STRICT;
CREATE TABLE operations (
 operation BLOB PRIMARY KEY CHECK(length(operation)=16), kind INTEGER NOT NULL CHECK(kind BETWEEN 0 AND 6),
 fingerprint BLOB NOT NULL CHECK(length(fingerprint)=32), revision INTEGER NOT NULL UNIQUE CHECK(revision>0),
 first_pid INTEGER, last_pid INTEGER,
 CHECK((kind=2 AND first_pid>=0 AND last_pid>=first_pid) OR (kind!=2 AND first_pid IS NULL AND last_pid IS NULL))
) STRICT;
CREATE TABLE prepared (
 topic BLOB NOT NULL, idx INTEGER NOT NULL, operation BLOB NOT NULL UNIQUE REFERENCES operations(operation),
 receipt BLOB NOT NULL CHECK(length(receipt)=320), FOREIGN KEY(topic,idx) REFERENCES partitions(topic,idx),
 PRIMARY KEY(topic,idx)
) STRICT;
"#;

pub(super) fn worker(
    root: RootLease,
    mode: OpenMode,
    limits: Limits,
    fence: Arc<Fence>,
    receiver: mpsc::Receiver<Envelope>,
    output: Output<Result<CatalogResult, CatalogError>>,
    startup: Credits,
) {
    let opened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Sql::open(root, mode, limits, fence.clone())
    }));
    let mut sql = match opened {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            output.complete(Err(e));
            return;
        }
        Err(_) => {
            fence.closed.store(true, Ordering::Release);
            output.complete(Err(CatalogError::Unknown));
            return;
        }
    };
    match sql.view(startup) {
        Ok(v) => output.complete(Ok(CatalogResult::View(v))),
        Err(e) => {
            output.complete(Err(e));
            return;
        }
    }
    for e in receiver {
        let result = if fence.closed.load(Ordering::Acquire) {
            Err(CatalogError::Closed)
        } else {
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                sql.apply(e.command, e.result)
            })) {
                Ok(r) => r,
                Err(_) => {
                    fence.closed.store(true, Ordering::Release);
                    Err(CatalogError::Unknown)
                }
            }
        };
        // Any SQLite/system error is an unknown accepted outcome. Never expose a
        // guessed delta after a failed commit or rollback; reopen is required.
        let result = match result {
            Err(CatalogError::Sql(_) | CatalogError::System(_)) => {
                fence.closed.store(true, Ordering::Release);
                Err(CatalogError::Unknown)
            }
            r => r,
        };
        drop(e._mutation);
        e.output.complete(result);
    }
}
struct Sql {
    conn: Connection,
    path: PathBuf,
    database_inode: (u64, u64),
    root: RootLease,
    identity: CatalogIdentity,
    limits: Limits,
    fence: Arc<Fence>,
    #[cfg(test)]
    pause: Option<(std::path::PathBuf, bool)>,
    #[cfg(test)]
    gate: Option<Arc<FixtureGate>>,
}
impl Sql {
    fn open(
        root: RootLease,
        mode: OpenMode,
        limits: Limits,
        fence: Arc<Fence>,
    ) -> Result<Self, CatalogError> {
        qualify_heap_limit(limits.cache_bytes)?;
        // SQLite NOFOLLOW rejects /proc descriptor symlinks. Its stock Unix VFS
        // therefore receives a witnessed stable pathname, not a claimed openat
        // guarantee. Moving/replacing this live namespace is unsupported.
        let path = std::fs::read_link(format!("/proc/self/fd/{}", root.descriptor().fd))?;
        validate_directory(&path, &root)?;
        let database = path.join("catalog.sqlite");
        let before = validate_file(&database, &root, true, limits.disk_bytes / 2 - 65536)?;
        validate_file(
            &path.join("catalog.sqlite-journal"),
            &root,
            true,
            limits.disk_bytes / 2,
        )?;
        let (identity, definition) = match mode {
            OpenMode::Format {
                identity,
                internal_topic,
            } => (identity, Some(internal_topic)),
            OpenMode::Existing { identity } => (identity, None),
        };
        if definition.is_some() {
            // No authority inference from filenames and no adoption of an empty
            // pre-existing DB. Root flock is already held by canonical custody.
            if std::fs::read_dir(&path)?.next().is_some() {
                return Err(CatalogError::Conflict);
            }
        }
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW
            | if definition.is_some() {
                OpenFlags::SQLITE_OPEN_CREATE
            } else {
                OpenFlags::empty()
            };
        let conn = Connection::open_with_flags(&database, flags)?;
        validate_directory(&path, &root)?;
        let after = validate_file(&database, &root, false, limits.disk_bytes / 2 - 65536)?
            .ok_or(CatalogError::Identity)?;
        if before.is_some_and(|inode| inode != after) {
            return Err(CatalogError::Identity);
        }
        if definition.is_none()
            && (pragma_i(&conn, "application_id")? != APPLICATION_ID
                || pragma_i(&conn, "user_version")? != SCHEMA_VERSION)
        {
            return Err(CatalogError::Schema);
        }
        conn.busy_timeout(Duration::from_millis(100))?;
        conn.set_limit(
            rusqlite::limits::Limit::SQLITE_LIMIT_LENGTH,
            limits.view_bytes.min(i32::MAX as u64) as i32,
        )?;
        conn.set_limit(rusqlite::limits::Limit::SQLITE_LIMIT_SQL_LENGTH, 64 * 1024)?;
        conn.execute_batch("PRAGMA trusted_schema=OFF; PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=EXTRA; PRAGMA mmap_size=0; PRAGMA temp_store=MEMORY;")?;
        conn.pragma_update(None, "cache_size", -(limits.cache_bytes as i64 / 1024))?;
        let page_size = pragma_i(&conn, "page_size")?;
        // DELETE rollback can journal every database page. Bound DB to <half the
        // combined DB/journal allowance, with fixed journal/header safety room.
        let pages = (limits.disk_bytes / 2 - 65536) / page_size as u64;
        if pages < 16 {
            return Err(CatalogError::Invalid);
        }
        let actual: i64 =
            conn.query_row(&format!("PRAGMA max_page_count={pages}"), [], |r| r.get(0))?;
        if actual > pages as i64 {
            return Err(CatalogError::Exhausted);
        }
        let mut s = Self {
            conn,
            path,
            database_inode: after,
            root,
            identity,
            limits,
            fence,
            #[cfg(test)]
            pause: None,
            #[cfg(test)]
            gate: None,
        };
        s.settings()?;
        if let Some(d) = definition {
            let tx = s.conn.transaction()?;
            tx.execute_batch(SCHEMA)?;
            tx.pragma_update(None, "application_id", APPLICATION_ID)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
            tx.execute(
                "INSERT INTO authority VALUES(1,?1,?2,?3,?4,1,1,0,?5,?6,-1,1,?7,?8,?9)",
                params![
                    identity.cluster.as_bytes(),
                    identity.broker.as_bytes(),
                    identity.broker_id,
                    identity.directory.as_bytes(),
                    d.id.as_bytes(),
                    d.partitions,
                    s.limits.producer_expiration_ms,
                    s.limits.offset_retention_ms,
                    d.broker_time
                ],
            )?;
            insert_topic(&tx, &d, 1, 1)?;
            insert_operation(&tx, d.operation, 0, fingerprint_definition(&d), 1, None)?;
            tx.commit()?;
            // SQLite EXTRA protects journal unlink; explicit namespace sync also
            // protects the newly formatted root and every newly created ancestor.
            s.sync_ancestors()?;
        }
        s.validate()?;
        Ok(s)
    }
    fn settings(&self) -> Result<(), CatalogError> {
        // The library-wide ceiling includes all connections and internal cache
        // allocations. We do not install custom allocators or external page pools.
        if unsafe { rusqlite::ffi::sqlite3_hard_heap_limit64(-1) } != self.limits.cache_bytes as i64
            || unsafe { rusqlite::ffi::sqlite3_memory_used() } <= 0
        {
            return Err(CatalogError::Schema);
        }
        let journal: String = self
            .conn
            .pragma_query_value(None, "journal_mode", |r| r.get(0))?;
        if journal != "delete"
            || pragma_i(&self.conn, "synchronous")? != 3
            || pragma_i(&self.conn, "foreign_keys")? != 1
            || pragma_i(&self.conn, "mmap_size")? != 0
            || pragma_i(&self.conn, "cache_size")? != -(self.limits.cache_bytes as i64 / 1024)
        {
            return Err(CatalogError::Schema);
        }
        Ok(())
    }
    fn sync_ancestors(&self) -> Result<(), CatalogError> {
        File::open(format!("/proc/self/fd/{}", self.root.descriptor().fd))?.sync_all()?;
        let path = Path::new(
            std::str::from_utf8(&self.root.input()[..self.root.input().len() - 1])
                .map_err(|_| CatalogError::Invalid)?,
        );
        let mut parent = path.parent();
        while let Some(p) = parent {
            File::open(p)?.sync_all()?;
            parent = p.parent();
        }
        Ok(())
    }
    fn validate(&self) -> Result<(), CatalogError> {
        if pragma_i(&self.conn, "application_id")? != APPLICATION_ID
            || pragma_i(&self.conn, "user_version")? != SCHEMA_VERSION
        {
            return Err(CatalogError::Schema);
        }
        let stored: Vec<String> = self
            .conn
            .prepare("SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY name")?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        let mut expected: Vec<&str> = SCHEMA
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        let mut actual: Vec<&str> = stored.iter().map(String::as_str).collect();
        expected.sort_unstable();
        actual.sort_unstable();
        if actual != expected {
            return Err(CatalogError::Schema);
        }
        let integrity: String = self
            .conn
            .query_row("PRAGMA quick_check", [], |r| r.get(0))?;
        if integrity != "ok" {
            return Err(CatalogError::Schema);
        }
        if self
            .conn
            .prepare("PRAGMA foreign_key_check")?
            .query([])?
            .next()?
            .is_some()
        {
            return Err(CatalogError::Schema);
        }
        let p = self.preconditions()?;
        if p.identity != self.identity {
            return Err(CatalogError::Identity);
        }
        self.check_bounds()?;
        let (producer_expiration, offset_retention): (u64, u64) = self.conn.query_row(
            "SELECT producer_expiration,offset_retention FROM authority",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        if producer_expiration != self.limits.producer_expiration_ms
            || offset_retention != self.limits.offset_retention_ms
        {
            return Err(CatalogError::Conflict);
        }
        let (highest, count): (u64, u64) =
            self.conn
                .query_row("SELECT max(revision),count(*) FROM operations", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
        let boots: u64 =
            self.conn
                .query_row("SELECT count(*) FROM operations WHERE kind=1", [], |r| {
                    r.get(0)
                })?;
        if highest != p.revision || count != p.revision || boots + 1 != p.incarnation {
            return Err(CatalogError::Schema);
        }
        let high: i64 = self
            .conn
            .query_row("SELECT producer_high FROM authority", [], |r| r.get(0))?;
        let mut prior = -1i64;
        let mut ranges = self
            .conn
            .prepare("SELECT first_pid,last_pid FROM operations WHERE kind=2 ORDER BY revision")?;
        for range in ranges.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))? {
            let (first, last) = range?;
            if prior.checked_add(1) != Some(first) || last < first {
                return Err(CatalogError::Schema);
            }
            prior = last;
        }
        if high != prior {
            return Err(CatalogError::Schema);
        }
        let unsupported: i64 = self.conn.query_row(
            "SELECT count(*) FROM topics WHERE retention_ms!=-1 OR retention_bytes IS NOT NULL",
            [],
            |r| r.get(0),
        )?;
        if unsupported != 0 {
            return Err(CatalogError::Schema);
        }
        let incomplete:i64=self.conn.query_row("SELECT count(*) FROM topics t WHERE (SELECT count(*) FROM partitions p WHERE p.topic=t.id)!=t.partitions OR (SELECT max(idx) FROM partitions p WHERE p.topic=t.id)!=t.partitions-1",[],|r|r.get(0))?;
        let layout:i64=self.conn.query_row("SELECT count(*) FROM authority a JOIN topics t ON t.id=a.internal_topic WHERE t.partitions=a.buckets",[],|r|r.get(0))?;
        if incomplete != 0 || layout != 1 {
            return Err(CatalogError::Schema);
        }
        let bad_active:bool=self.conn.query_row("SELECT EXISTS(SELECT 1 FROM topics t WHERE t.active=1 AND (SELECT count(*) FROM prepared p WHERE p.topic=t.id)!=t.partitions)",[],|r|r.get(0))?;
        let bad_ready:bool=self.conn.query_row("SELECT EXISTS(SELECT 1 FROM authority a JOIN partitions p JOIN topics t ON t.id=p.topic WHERE a.bootstrap=1 AND (t.active=0 OR p.ready_boot!=a.incarnation))",[],|r|r.get(0))?;
        if bad_active || bad_ready {
            return Err(CatalogError::Schema);
        }
        let mut receipts=self.conn.prepare("SELECT p.receipt,o.fingerprint,o.kind FROM prepared p JOIN operations o ON o.operation=p.operation")?;
        for row in receipts.query_map([], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })? {
            let (receipt, fingerprint, kind) = row?;
            if kind != 3 || fingerprint.as_slice() != Sha256::digest(&receipt).as_slice() {
                return Err(CatalogError::Schema);
            }
        }
        self.fence
            .incarnation
            .store(p.incarnation, Ordering::Release);
        self.fence.producer_high.store(high, Ordering::Release);
        self.fence.revision.store(p.revision, Ordering::Release);
        Ok(())
    }
    fn check_bounds(&self) -> Result<(), CatalogError> {
        for (table, max) in [
            ("topics", self.limits.topics.min(self.limits.intents)),
            ("partitions", self.limits.partitions),
            ("operations", self.limits.operations),
            ("prepared", self.limits.partitions),
        ] {
            let n: i64 =
                self.conn
                    .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?;
            if n < 0 || n as u64 > max {
                return Err(CatalogError::Exhausted);
            }
        }
        Ok(())
    }
    fn preconditions(&self) -> Result<Preconditions, CatalogError> {
        self.conn.query_row("SELECT cluster,broker,broker_id,directory,revision,incarnation FROM authority WHERE singleton=1",[],|r| {
            let id=CatalogIdentity {cluster:ClusterId::from_bytes(blob16(r,0)?).map_err(conversion)?,broker:BrokerUuid::from_bytes(blob16(r,1)?).map_err(conversion)?,broker_id:r.get(2)?,directory:DirectoryId::from_bytes(blob16(r,3)?).map_err(conversion)?};
            Ok(Preconditions {identity:id,revision:r.get(4)?,incarnation:r.get(5)?})
        }).map_err(Into::into)
    }
    fn view(&self, lease: Credits) -> Result<CatalogView, CatalogError> {
        self.check_bounds()?;
        let mut stmt=self.conn.prepare("SELECT t.id,t.name,t.partitions,t.max_message,t.retention_ms,t.retention_bytes,t.segment_bytes,t.segment_ms,t.operation,t.broker_time,t.created_revision,t.created_boot,(SELECT count(*) FROM prepared p WHERE p.topic=t.id)  ,t.active FROM topics t ORDER BY t.name")?;
        let mut rows = stmt.query([])?;
        let mut topics = Vec::new();
        let mut bytes = std::mem::size_of::<CatalogView>() as u64;
        while let Some(r) = rows.next()? {
            let d = definition_row(r)?;
            bytes = bytes
                .checked_add(
                    std::mem::size_of::<TopicView>() as u64 + d.name.capacity() as u64 + 64,
                )
                .ok_or(CatalogError::Exhausted)?;
            if bytes > self.limits.view_bytes / 2 {
                return Err(CatalogError::Exhausted);
            }
            topics.push(TopicView {
                definition: d,
                creation_revision: r.get(10)?,
                creation_incarnation: r.get(11)?,
                prepared_partitions: r.get(12)?,
                active: r.get(13)?,
            });
        }
        let (internal, buckets, high) = self.conn.query_row(
            "SELECT internal_topic,buckets,producer_high FROM authority",
            [],
            |r| Ok((blob16(r, 0)?, r.get(1)?, r.get(2)?)),
        )?;
        Ok(CatalogView {
            preconditions: self.preconditions()?,
            internal_topic: TopicId::from_bytes(internal).map_err(|_| CatalogError::Identity)?,
            coordinator_buckets: buckets,
            producer_high_water: high,
            producer_expiration_ms: self.limits.producer_expiration_ms,
            offset_retention_ms: self.limits.offset_retention_ms,
            topics,
            serving: self
                .conn
                .query_row("SELECT bootstrap FROM authority", [], |r| r.get(0))?,
            _lease: lease,
        })
    }
    fn apply(&mut self, command: Command, result: Credits) -> Result<CatalogResult, CatalogError> {
        self.verify_paths()?;
        match command {
            #[cfg(test)]
            Command::FixtureHeapPressure { observed } => {
                let allocation: rusqlite::Result<i64> = self.conn.query_row(
                    "SELECT length(randomblob(?1))",
                    [self.limits.cache_bytes],
                    |r| r.get(0),
                );
                if matches!(&allocation, Err(rusqlite::Error::SqliteFailure(e, _)) if e.code == rusqlite::ErrorCode::OutOfMemory)
                {
                    observed.store(true, std::sync::atomic::Ordering::Release);
                }
                allocation?;
                Err(CatalogError::Schema)
            }
            #[cfg(test)]
            Command::FixtureHold { gate } => {
                self.gate = Some(gate);
                Ok(CatalogResult::View(self.view(result)?))
            }
            #[cfg(test)]
            Command::FixtureRollback => {
                self.conn.execute_batch("CREATE TEMP TRIGGER fixture_rollback BEFORE INSERT ON topics BEGIN SELECT RAISE(ROLLBACK, 'injected transaction rollback'); END;")?;
                Ok(CatalogResult::View(self.view(result)?))
            }
            #[cfg(test)]
            Command::FixturePause {
                marker,
                after_commit,
            } => {
                self.pause = Some((marker, after_commit));
                Ok(CatalogResult::View(self.view(result)?))
            }
            Command::View => Ok(CatalogResult::View(self.view(result)?)),
            Command::Qualification => self.qualification(result),
            Command::RecoverCreation {
                expected,
                topic,
                partition,
                operation,
            } => {
                self.expected(expected)?;
                let active: bool = self
                    .conn
                    .query_row(
                        "SELECT active FROM topics WHERE id=?1",
                        [topic.as_bytes()],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or(CatalogError::Conflict)?;
                if active {
                    return Err(CatalogError::Conflict);
                }
                self.creation(topic, partition, operation, result)
                    .map(CatalogResult::Creation)
            }
            Command::BeginBoot {
                expected,
                operation,
            } => {
                if expected.identity != self.identity {
                    return Err(CatalogError::Identity);
                }

                let mut h = Sha256::new();
                h.update([1]);
                h.update(expected.incarnation.to_le_bytes());
                let fingerprint: [u8; 32] = h.finalize().into();
                if self.retry(operation, 1, fingerprint)?.is_some() {
                    if self.preconditions()?.incarnation != next(expected.incarnation)? {
                        return Err(CatalogError::Stale);
                    }
                    return Ok(CatalogResult::View(self.view(result)?));
                }
                self.expected(expected)?;
                let incarnation = next(expected.incarnation)?;
                let revision = next(expected.revision)?;
                self.operation_room()?;
                let tx = self.conn.transaction()?;
                tx.execute(
                    "UPDATE authority SET incarnation=?1, revision=?2,bootstrap=0",
                    params![incarnation, revision],
                )?;
                let exhausted: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM partitions p JOIN topics t ON t.id=p.topic WHERE t.active=1 AND p.assigned_epoch=2147483647)", [], |r| r.get(0))?;
                if exhausted {
                    return Err(CatalogError::Exhausted);
                }
                tx.execute("UPDATE partitions SET assigned_epoch=assigned_epoch+1,ready_boot=0 WHERE topic IN(SELECT id FROM topics WHERE active=1)", [])?;
                insert_operation(&tx, operation, 1, fingerprint, revision, None)?;
                tx.commit()?;
                self.publish()?;
                Ok(CatalogResult::View(self.view(result)?))
            }
            Command::CreateTopic {
                expected,
                definition,
            } => {
                self.expected_identity(expected)?;
                let fp = fingerprint_definition(&definition);
                if self.retry(definition.operation, 0, fp)?.is_some() {
                    return Ok(CatalogResult::View(self.view(result)?));
                }
                self.expected(expected)?;
                self.operation_room()?;
                let topics: i64 = self
                    .conn
                    .query_row("SELECT count(*) FROM topics", [], |r| r.get(0))?;
                let partitions: i64 =
                    self.conn
                        .query_row("SELECT count(*) FROM partitions", [], |r| r.get(0))?;
                if topics as u64 >= self.limits.topics.min(self.limits.intents)
                    || partitions as u64 + u64::from(definition.partitions) > self.limits.partitions
                {
                    return Err(CatalogError::Exhausted);
                }
                let collision: bool = self.conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM topics WHERE id=?1 OR name=?2)",
                    params![definition.id.as_bytes(), definition.name],
                    |r| r.get(0),
                )?;
                if collision {
                    return Err(CatalogError::Conflict);
                }
                let floor: i64 =
                    self.conn
                        .query_row("SELECT last_broker_time FROM authority", [], |r| r.get(0))?;
                if definition.broker_time < floor {
                    return Err(CatalogError::Stale);
                }
                // Guarantee the complete future view fits before durable mutation.
                let names: i64 = self.conn.query_row(
                    "SELECT coalesce(sum(length(name)),0) FROM topics",
                    [],
                    |r| r.get(0),
                )?;
                if (topics as u64 + 1) * (std::mem::size_of::<TopicView>() as u64 + 64)
                    + names as u64
                    + definition.name.len() as u64
                    + 512
                    > self.limits.view_bytes / 2
                {
                    return Err(CatalogError::Exhausted);
                }
                let revision = next(expected.revision)?;
                let tx = self.conn.transaction()?;
                insert_topic(&tx, &definition, revision, expected.incarnation)?;
                insert_operation(&tx, definition.operation, 0, fp, revision, None)?;
                tx.execute(
                    "UPDATE authority SET revision=?1,last_broker_time=?2,bootstrap=0",
                    params![revision, definition.broker_time],
                )?;
                #[cfg(test)]
                if let Some(gate) = &self.gate {
                    gate.hold();
                }
                #[cfg(test)]
                if let Some((marker, false)) = &self.pause {
                    tx.cache_flush()?;
                    pause_for_kill(marker)?;
                }
                tx.commit()?;
                #[cfg(test)]
                if let Some((marker, true)) = &self.pause {
                    pause_for_kill(marker)?;
                }
                self.publish()?;
                Ok(CatalogResult::View(self.view(result)?))
            }
            Command::ActivateTopic {
                expected,
                topic,
                operation,
                receipts,
            } => {
                self.expected(expected)?;
                self.operation_room()?;
                let (partitions, active): (u32, bool) = self.conn.query_row(
                    "SELECT partitions,active FROM topics WHERE id=?1",
                    [topic.as_bytes()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                if active || receipts.len() != partitions as usize {
                    return Err(CatalogError::Conflict);
                }
                let mut hash = Sha256::new();
                hash.update(topic.as_bytes());
                for (index, e) in receipts.iter().enumerate() {
                    if e.identity().partition.topic() != topic
                        || e.identity().partition.index() != index as i32
                    {
                        return Err(CatalogError::Identity);
                    }
                    let i = self.intent(topic, index as i32, e.operation())?;
                    validate_prepared(&i, &self.root, expected.incarnation, *e)?;
                    let bytes = prepared_bytes(*e);
                    let saved: Vec<u8> = self.conn.query_row(
                        "SELECT receipt FROM prepared WHERE topic=?1 AND idx=?2",
                        params![topic.as_bytes(), index as i32],
                        |r| r.get(0),
                    )?;
                    if saved.as_slice() != bytes {
                        return Err(CatalogError::Identity);
                    }
                    hash.update(bytes);
                }
                let revision = next(expected.revision)?;
                let tx = self.conn.transaction()?;
                tx.execute("UPDATE topics SET active=1 WHERE id=?1", [topic.as_bytes()])?;
                tx.execute("UPDATE authority SET revision=?1,bootstrap=0", [revision])?;
                insert_operation(&tx, operation, 4, hash.finalize().into(), revision, None)?;
                tx.commit()?;
                self.publish()?;
                Ok(CatalogResult::View(self.view(result)?))
            }
            Command::RecoverStorage {
                expected,
                topic,
                partition,
                operation,
            } => {
                self.expected(expected)?;
                let active: bool = self
                    .conn
                    .query_row(
                        "SELECT active FROM topics WHERE id=?1",
                        [topic.as_bytes()],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or(CatalogError::Conflict)?;
                if !active {
                    return Err(CatalogError::Conflict);
                }
                // Presence of the exact persisted preparation receipt is mandatory.
                let saved: Vec<u8> = self.conn.query_row(
                    "SELECT receipt FROM prepared WHERE topic=?1 AND idx=?2",
                    params![topic.as_bytes(), partition],
                    |r| r.get(0),
                )?;
                let creation = self.creation(topic, partition, operation, result)?;
                if saved.len() != 320
                    || saved[..16] != self.identity.cluster.as_bytes()[..]
                    || saved[16..32] != topic.as_bytes()[..]
                    || saved[32..48] != self.identity.broker.as_bytes()[..]
                    || saved[48..64] != self.identity.directory.as_bytes()[..]
                    || saved[64..80] != operation
                    || u64::from_le_bytes(saved[80..88].try_into().unwrap()) != partition as u64
                    || u64::from_le_bytes(saved[88..96].try_into().unwrap())
                        != self.root.identity().device()
                    || u64::from_le_bytes(saved[96..104].try_into().unwrap())
                        != self.root.identity().inode()
                    || u64::from_le_bytes(saved[104..112].try_into().unwrap())
                        != creation.intent.catalog_revision
                    || u64::from_le_bytes(saved[112..120].try_into().unwrap())
                        != creation.intent.config_revision.get()
                {
                    return Err(CatalogError::Identity);
                }
                let epoch: i32 = self.conn.query_row(
                    "SELECT assigned_epoch FROM partitions WHERE topic=?1 AND idx=?2",
                    params![topic.as_bytes(), partition],
                    |r| r.get(0),
                )?;
                Ok(CatalogResult::Storage(CommittedStorage {
                    creation,
                    epoch: LeaderEpoch::new(epoch).map_err(|_| CatalogError::Schema)?,
                }))
            }
            Command::RecordReady {
                expected,
                operation,
                evidence,
            } => {
                self.expected(expected)?;
                self.operation_room()?;
                let i = evidence.identity.partition;
                let (active,epoch):(bool,i32)=self.conn.query_row("SELECT t.active,p.assigned_epoch FROM topics t JOIN partitions p ON p.topic=t.id WHERE t.id=?1 AND p.idx=?2",params![i.topic().as_bytes(),i.index()],|r|Ok((r.get(0)?,r.get(1)?)))?;
                let intent = self.intent(i.topic(), i.index(), evidence.operation)?;
                if !active
                    || evidence.identity != intent.identity
                    || evidence.boot != expected.incarnation
                    || evidence.epoch != epoch
                    || evidence.root != self.root.identity()
                    || evidence.config != intent.config_revision.get()
                    || evidence.creation_revision != intent.catalog_revision
                    || evidence.frontiers.a != evidence.frontiers.c
                    || evidence.frontiers.d != evidence.frontiers.c
                    || evidence.frontiers.group_sequence == 0
                {
                    return Err(CatalogError::Identity);
                }
                let mut hash = Sha256::new();
                hash.update(i.topic().as_bytes());
                hash.update(i.index().to_le_bytes());
                hash.update(expected.incarnation.to_le_bytes());
                hash.update(epoch.to_le_bytes());
                let revision = next(expected.revision)?;
                let tx = self.conn.transaction()?;
                tx.execute(
                    "UPDATE partitions SET ready_boot=?1 WHERE topic=?2 AND idx=?3",
                    params![expected.incarnation, i.topic().as_bytes(), i.index()],
                )?;
                tx.execute("UPDATE authority SET revision=?1", [revision])?;
                insert_operation(&tx, operation, 5, hash.finalize().into(), revision, None)?;
                tx.commit()?;
                self.publish()?;
                Ok(CatalogResult::View(self.view(result)?))
            }
            Command::FinishBoot {
                expected,
                operation,
            } => {
                self.expected(expected)?;
                self.operation_room()?;
                let incomplete: bool=self.conn.query_row("SELECT EXISTS(SELECT 1 FROM partitions p JOIN topics t ON t.id=p.topic WHERE t.active=0 OR p.ready_boot!=?1)",[expected.incarnation],|r|r.get(0))?;
                if incomplete {
                    return Err(CatalogError::Conflict);
                }
                let revision = next(expected.revision)?;
                let tx = self.conn.transaction()?;
                tx.execute("UPDATE authority SET bootstrap=1,revision=?1", [revision])?;
                insert_operation(
                    &tx,
                    operation,
                    6,
                    Sha256::digest(expected.incarnation.to_le_bytes()).into(),
                    revision,
                    None,
                )?;
                tx.commit()?;
                self.publish()?;
                Ok(CatalogResult::View(self.view(result)?))
            }
            Command::ReserveProducerIds {
                expected,
                operation,
                count,
            } => {
                self.expected_identity(expected)?;
                let mut h = Sha256::new();
                h.update([2]);
                h.update(count.to_le_bytes());
                let fp = h.finalize().into();
                if let Some(revision) = self.retry(operation, 2, fp)? {
                    let (first, last) = self.conn.query_row(
                        "SELECT first_pid,last_pid FROM operations WHERE operation=?1",
                        [operation],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?;
                    return Ok(CatalogResult::ProducerRange(ProducerReservation {
                        first,
                        last,
                        revision,
                        _lease: result,
                    }));
                }
                self.expected(expected)?;
                self.operation_room()?;
                let high: i64 =
                    self.conn
                        .query_row("SELECT producer_high FROM authority", [], |r| r.get(0))?;
                let first = high.checked_add(1).ok_or(CatalogError::Exhausted)?;
                let last = high
                    .checked_add(i64::from(count))
                    .ok_or(CatalogError::Exhausted)?;
                let revision = next(expected.revision)?;
                let tx = self.conn.transaction()?;
                tx.execute(
                    "UPDATE authority SET producer_high=?1,revision=?2",
                    params![last, revision],
                )?;
                insert_operation(&tx, operation, 2, fp, revision, Some((first, last)))?;
                #[cfg(test)]
                if let Some(gate) = &self.gate {
                    gate.hold();
                }
                #[cfg(test)]
                if let Some((marker, false)) = &self.pause {
                    tx.cache_flush()?;
                    pause_for_kill(marker)?;
                }
                tx.commit()?;
                #[cfg(test)]
                if let Some((marker, true)) = &self.pause {
                    pause_for_kill(marker)?;
                }
                self.publish()?;
                Ok(CatalogResult::ProducerRange(ProducerReservation {
                    first,
                    last,
                    revision,
                    _lease: result,
                }))
            }
            Command::RecordPrepared {
                expected,
                operation,
                evidence,
            } => {
                self.expected_identity(expected)?;
                let encoded = prepared_bytes(evidence);
                let fp = Sha256::digest(encoded).into();
                if self.retry(operation, 3, fp)?.is_some() {
                    return Ok(CatalogResult::View(self.view(result)?));
                }
                self.expected(expected)?;
                self.operation_room()?;
                let intent = self.intent(
                    evidence.identity().partition.topic(),
                    evidence.identity().partition.index(),
                    evidence.operation(),
                )?;
                validate_prepared(&intent, &self.root, expected.incarnation, evidence)?;
                let exists: bool = self.conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM prepared WHERE topic=?1 AND idx=?2)",
                    params![
                        intent.identity.partition.topic().as_bytes(),
                        intent.identity.partition.index()
                    ],
                    |r| r.get(0),
                )?;
                if exists {
                    let mut prior: Vec<u8> = self.conn.query_row(
                        "SELECT receipt FROM prepared WHERE topic=?1 AND idx=?2",
                        params![
                            intent.identity.partition.topic().as_bytes(),
                            intent.identity.partition.index()
                        ],
                        |r| r.get(0),
                    )?;
                    if prior.len() != 320 {
                        return Err(CatalogError::Schema);
                    }
                    // Only the reconstructed execution boot/assignment may differ.
                    prior[136..152].copy_from_slice(&encoded[136..152]);
                    if prior.as_slice() != encoded {
                        return Err(CatalogError::Conflict);
                    }
                }
                let active: bool = self.conn.query_row(
                    "SELECT active FROM topics WHERE id=?1",
                    [intent.identity.partition.topic().as_bytes()],
                    |r| r.get(0),
                )?;
                if active {
                    return Err(CatalogError::Conflict);
                }
                let revision = next(expected.revision)?;
                let tx = self.conn.transaction()?;
                insert_operation(&tx, operation, 3, fp, revision, None)?;
                tx.execute(
                    "INSERT INTO prepared VALUES(?1,?2,?3,?4) ON CONFLICT(topic,idx) DO UPDATE SET operation=excluded.operation,receipt=excluded.receipt",
                    params![
                        intent.identity.partition.topic().as_bytes(),
                        intent.identity.partition.index(),
                        operation,
                        encoded.as_slice()
                    ],
                )?;
                tx.execute("UPDATE authority SET revision=?1", [revision])?;
                tx.commit()?;
                self.publish()?;
                Ok(CatalogResult::View(self.view(result)?))
            }
        }
    }
    fn expected_identity(&self, p: Preconditions) -> Result<(), CatalogError> {
        if p.identity != self.identity {
            return Err(CatalogError::Identity);
        }
        if p.incarnation != self.preconditions()?.incarnation {
            return Err(CatalogError::Stale);
        }
        Ok(())
    }
    fn expected(&self, p: Preconditions) -> Result<(), CatalogError> {
        self.expected_identity(p)?;
        if p != self.preconditions()? {
            return Err(CatalogError::Stale);
        }
        Ok(())
    }
    fn operation_room(&self) -> Result<(), CatalogError> {
        let count: i64 = self
            .conn
            .query_row("SELECT count(*) FROM operations", [], |r| r.get(0))?;
        if count as u64 >= self.limits.operations {
            Err(CatalogError::Exhausted)
        } else {
            Ok(())
        }
    }
    fn retry(&self, op: [u8; 16], kind: i64, fp: [u8; 32]) -> Result<Option<u64>, CatalogError> {
        let old: Option<(i64, Vec<u8>, u64)> = self
            .conn
            .query_row(
                "SELECT kind,fingerprint,revision FROM operations WHERE operation=?1",
                [op],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        match old {
            Some((k, h, r)) if k == kind && h == fp => Ok(Some(r)),
            Some(_) => Err(CatalogError::Conflict),
            None => Ok(None),
        }
    }
    fn verify_paths(&self) -> Result<(), CatalogError> {
        let checked = (|| {
            validate_directory(&self.path, &self.root)?;
            if validate_file(
                &self.path.join("catalog.sqlite"),
                &self.root,
                false,
                self.limits.disk_bytes / 2 - 65536,
            )? != Some(self.database_inode)
            {
                return Err(CatalogError::Identity);
            }
            validate_file(
                &self.path.join("catalog.sqlite-journal"),
                &self.root,
                true,
                self.limits.disk_bytes / 2,
            )?;
            Ok(())
        })();
        if checked.is_err() {
            self.fence.closed.store(true, Ordering::Release);
            return Err(CatalogError::Unknown);
        }
        Ok(())
    }
    fn publish(&self) -> Result<(), CatalogError> {
        self.verify_paths()?;
        let p = self.preconditions()?;
        let high: i64 = self
            .conn
            .query_row("SELECT producer_high FROM authority", [], |r| r.get(0))?;
        self.fence.producer_high.store(high, Ordering::Release);
        self.fence.revision.store(p.revision, Ordering::Release);
        self.fence
            .incarnation
            .store(p.incarnation, Ordering::Release);
        Ok(())
    }
    fn intent(
        &self,
        topic: TopicId,
        partition: i32,
        operation: [u8; 16],
    ) -> Result<CreationIntent, CatalogError> {
        let definition:Option<(u64,u64,i64)>=self.conn.query_row("SELECT t.created_revision,t.created_boot,t.broker_time FROM topics t JOIN partitions p ON p.topic=t.id WHERE t.id=?1 AND p.idx=?2 AND t.operation=?3",params![topic.as_bytes(),partition,operation],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let (revision, boot, time) = definition.ok_or(CatalogError::Conflict)?;
        let intent = CreationIntent {
            identity: StorageIdentity {
                partition: PartitionId::new(self.identity.cluster, topic, partition)
                    .map_err(|_| CatalogError::Identity)?,
                broker: self.identity.broker,
                directory: self.identity.directory,
            },
            operation,
            catalog_revision: revision,
            config_revision: ConfigVersion::new(1).unwrap(),
            creation_epoch: LeaderEpoch::new(0).unwrap(),
            creation_broker_incarnation: boot,
            segment_generation: 1,
            checkpoint_generation: 2,
            generation_high_water: 2,
            checkpoint_revision: 1,
            state_revision: 1,
            broker_time: time,
        };
        intent.validate().map_err(|_| CatalogError::Schema)?;
        Ok(intent)
    }
    fn creation(
        &self,
        topic: TopicId,
        partition: i32,
        operation: [u8; 16],
        lease: Credits,
    ) -> Result<CommittedCreation, CatalogError> {
        let intent = self.intent(topic, partition, operation)?;
        let p = self.preconditions()?;
        let (internal, coordinator_buckets): ([u8; 16], u32) =
            self.conn
                .query_row("SELECT internal_topic,buckets FROM authority", [], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })?;
        let internal_topic = TopicId::from_bytes(internal).map_err(|_| CatalogError::Identity)?;
        Ok(CommittedCreation {
            intent,
            root: self.root.try_clone()?,
            fence: self.fence.clone(),
            boot: p.incarnation,
            observed_revision: p.revision,
            internal_topic,
            coordinator_buckets,
            _lease: lease,
        })
    }
    fn qualification(&self, lease: Credits) -> Result<CatalogResult, CatalogError> {
        let mut stmt = self.conn.prepare("PRAGMA compile_options")?;
        let compile_options = stmt
            .query_map([], |r| r.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        let bytes = compile_options
            .iter()
            .map(|s| s.capacity() + std::mem::size_of::<String>())
            .sum::<usize>();
        if bytes as u64 > self.limits.view_bytes / 2 {
            return Err(CatalogError::Exhausted);
        }
        Ok(CatalogResult::Qualification(SqliteQualification {
            version: rusqlite::version().into(),
            source_id: self
                .conn
                .query_row("SELECT sqlite_source_id()", [], |r| r.get(0))?,
            compile_options,
            journal_mode: self
                .conn
                .pragma_query_value(None, "journal_mode", |r| r.get(0))?,
            synchronous: pragma_i(&self.conn, "synchronous")?,
            foreign_keys: pragma_i(&self.conn, "foreign_keys")?,
            mmap_size: pragma_i(&self.conn, "mmap_size")?,
            cache_size: pragma_i(&self.conn, "cache_size")?,
            page_size: pragma_i(&self.conn, "page_size")?,
            max_page_count: pragma_i(&self.conn, "max_page_count")?,
            hard_heap_limit: unsafe { rusqlite::ffi::sqlite3_hard_heap_limit64(-1) },
            heap_used: unsafe { rusqlite::ffi::sqlite3_memory_used() },
            heap_high_water: unsafe { rusqlite::ffi::sqlite3_memory_highwater(0) },
            _lease: lease,
        }))
    }
}
fn pragma_i(c: &Connection, name: &str) -> Result<i64, rusqlite::Error> {
    c.pragma_query_value(None, name, |r| r.get(0))
}
fn conversion(e: impl std::error::Error + Send + Sync + 'static) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Blob, Box::new(e))
}
fn blob16(r: &rusqlite::Row<'_>, n: usize) -> Result<[u8; 16], rusqlite::Error> {
    r.get::<_, Vec<u8>>(n)?
        .try_into()
        .map_err(|_| conversion(std::io::Error::other("identity length")))
}
fn next(n: u64) -> Result<u64, CatalogError> {
    if n >= i64::MAX as u64 {
        Err(CatalogError::Exhausted)
    } else {
        Ok(n + 1)
    }
}
fn insert_topic(
    c: &Connection,
    d: &TopicDefinition,
    revision: u64,
    boot: u64,
) -> Result<(), CatalogError> {
    c.execute(
        "INSERT INTO topics VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,0)",
        params![
            d.id.as_bytes(),
            d.name,
            d.partitions,
            d.config.max_message_bytes,
            d.config.retention_ms,
            d.config.retention_bytes,
            d.config.segment_bytes,
            d.config.segment_ms,
            d.operation,
            revision,
            boot,
            d.broker_time
        ],
    )?;
    let mut stmt = c.prepare("INSERT INTO partitions VALUES(?1,?2,1,0,1,2,2,1,1,0,0)")?;
    for idx in 0..d.partitions {
        stmt.execute(params![d.id.as_bytes(), idx])?;
    }
    Ok(())
}
fn insert_operation(
    c: &Connection,
    op: [u8; 16],
    kind: i64,
    fp: [u8; 32],
    revision: u64,
    pids: Option<(i64, i64)>,
) -> Result<(), CatalogError> {
    c.execute(
        "INSERT INTO operations VALUES(?1,?2,?3,?4,?5,?6)",
        params![op, kind, fp, revision, pids.map(|r| r.0), pids.map(|r| r.1)],
    )?;
    Ok(())
}
fn fingerprint_definition(d: &TopicDefinition) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update([0]);
    h.update(d.id.as_bytes());
    h.update((d.name.len() as u64).to_le_bytes());
    h.update(d.name.as_bytes());
    h.update(d.partitions.to_le_bytes());
    for n in [
        d.config.max_message_bytes,
        d.config.retention_ms as u64,
        d.config.retention_bytes.unwrap_or(u64::MAX),
        d.config.segment_bytes,
        d.config.segment_ms,
        d.broker_time as u64,
    ] {
        h.update(n.to_le_bytes());
    }
    h.finalize().into()
}
fn definition_row(r: &rusqlite::Row<'_>) -> Result<TopicDefinition, rusqlite::Error> {
    Ok(TopicDefinition {
        id: TopicId::from_bytes(blob16(r, 0)?).map_err(conversion)?,
        name: r.get(1)?,
        partitions: r.get(2)?,
        config: TopicConfig {
            max_message_bytes: r.get(3)?,
            retention_ms: r.get(4)?,
            retention_bytes: r.get(5)?,
            segment_bytes: r.get(6)?,
            segment_ms: r.get(7)?,
        },
        operation: blob16(r, 8)?,
        broker_time: r.get(9)?,
    })
}
fn validate_prepared(
    i: &CreationIntent,
    root: &RootLease,
    boot: u64,
    e: PreparedStorage,
) -> Result<(), CatalogError> {
    if e.identity() != i.identity
        || e.root() != root.identity()
        || e.operation() != i.operation
        || e.catalog_revision() != i.catalog_revision
        || e.config_revision() != i.config_revision.get()
        || e.creation_epoch() != i.creation_epoch.get()
        || e.current_epoch() != i.creation_epoch.get()
        || e.broker_incarnation() != boot
        || e.segment_generation() != i.segment_generation
        || e.checkpoint_generation() != i.checkpoint_generation
        || e.generation_high_water() != i.generation_high_water
        || e.checkpoint_revision() != i.checkpoint_revision
        || e.state_revision() != i.state_revision
        || e.initial_broker_time() != i.broker_time
        || e.l() != 0
        || e.c() != 0
        || e.group_sequence() != 0
        || e.source_position() != 160
        || [
            e.intent_sha256(),
            e.segment_sha256(),
            e.checkpoint_sha256(),
            e.state_sha256(),
            e.inventory_sha256(),
        ]
        .contains(&[0; 32])
    {
        return Err(CatalogError::Identity);
    }
    Ok(())
}
fn prepared_bytes(e: PreparedStorage) -> [u8; 320] {
    let mut b = [0; 320];
    let mut at = 0;
    for bytes in [
        e.identity().partition.cluster().as_bytes().as_slice(),
        e.identity().partition.topic().as_bytes(),
        e.identity().broker.as_bytes(),
        e.identity().directory.as_bytes(),
        &e.operation(),
    ] {
        b[at..at + 16].copy_from_slice(bytes);
        at += 16;
    }
    for n in [
        e.identity().partition.index() as u64,
        e.root().device(),
        e.root().inode(),
        e.catalog_revision(),
        e.config_revision(),
        e.creation_epoch() as u64,
        e.current_epoch() as u64,
        e.broker_incarnation(),
        e.assignment_generation(),
        e.initial_broker_time() as u64,
    ] {
        b[at..at + 8].copy_from_slice(&n.to_le_bytes());
        at += 8;
    }
    for hash in [
        e.intent_sha256(),
        e.segment_sha256(),
        e.checkpoint_sha256(),
        e.state_sha256(),
        e.inventory_sha256(),
    ] {
        b[at..at + 32].copy_from_slice(&hash);
        at += 32;
    }
    b
}

#[cfg(test)]
fn pause_for_kill(marker: &Path) -> Result<(), CatalogError> {
    std::fs::write(marker, b"SQLite boundary reached")?;
    loop {
        std::thread::park();
    }
}

fn validate_directory(path: &Path, root: &RootLease) -> Result<(), CatalogError> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.is_dir()
        || metadata.dev() != root.identity().device()
        || metadata.ino() != root.identity().inode()
    {
        return Err(CatalogError::Identity);
    }
    Ok(())
}
fn validate_file(
    path: &Path,
    root: &RootLease,
    allow_absent: bool,
    max_bytes: u64,
) -> Result<Option<(u64, u64)>, CatalogError> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) if allow_absent && e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    if metadata.len() > max_bytes {
        return Err(CatalogError::Exhausted);
    }
    if !metadata.is_file() || metadata.nlink() != 1 || metadata.dev() != root.identity().device() {
        return Err(CatalogError::Identity);
    }
    Ok(Some((metadata.dev(), metadata.ino())))
}

fn qualify_heap_limit(bytes: u64) -> Result<(), CatalogError> {
    static HEAP: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    if bytes < 64 * 1024 || bytes > i64::MAX as u64 {
        return Err(CatalogError::Invalid);
    }
    let installed = *HEAP.get_or_init(|| {
        // SQLite's library-global allocator is thread-safe in the pinned bundled
        // build. First initialization fixes one process ceiling; later callers
        // may not enlarge it behind another catalog's resource reservation.
        unsafe { rusqlite::ffi::sqlite3_hard_heap_limit64(bytes as i64) };
        bytes
    });
    if installed != bytes {
        return Err(CatalogError::Conflict);
    }
    if unsafe { rusqlite::ffi::sqlite3_hard_heap_limit64(-1) } != bytes as i64 {
        return Err(CatalogError::Schema);
    }
    Ok(())
}
