//! The task that removes old data: which partitions it compacts and in which order,
//! retention beside it, failures, shutdown and deletion.

use super::*;
use crate::batch;
use crate::compact_kill_test::{Entry, batch_of};
use crate::crash_logs::logged;
use crate::log::files::fault;
use crate::log::now_ms;
use crate::topics::Partition;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

const TICK: Duration = Duration::from_millis(100);

fn config(dir: &Path) -> BrokerConfig {
    let listener: Listener = "127.0.0.1:0=127.0.0.1:0".parse().unwrap();
    let mut config = BrokerConfig::new(dir.to_path_buf(), vec![listener]);
    config.log.fsync = false;
    config.compaction_check_interval = TICK;
    config.retention_check_interval = TICK;
    config
}

fn settings(list: &[(&str, &str)]) -> BTreeMap<String, String> {
    list.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
}

/// A topic of one partition, which is returned.
fn topic(broker: &Broker, name: &str, list: &[(&str, &str)]) -> Arc<Partition> {
    let created = broker.topics.create(name, 1, settings(list)).unwrap().unwrap();
    created.partitions[0].clone()
}

/// Append one batch of records, each a key and a value, made at `time`.
fn append(log: &mut crate::log::PartitionLog, keys: &[String], value: &str, time: i64) {
    let entries: Vec<Entry> = keys
        .iter()
        .map(|key| Entry {
            offset: 0,
            time,
            key: Some(key.clone()),
            value: Some(value.to_string()),
        })
        .collect();
    let data = batch_of(&entries, None, 0);
    let batches = batch::split_and_validate(&data).unwrap();
    log.append(&data, &batches).unwrap();
}

/// Two sealed segments that hold the same keys, and one record in the segment being
/// written. It is done in one hold of the lock, so that no pass sees a part of it.
fn twice(partition: &Partition, time: i64) {
    let mut log = partition.log.lock().unwrap();
    for _ in 0..2 {
        append(&mut log, &["a".into(), "b".into()], "value", time);
        log.roll().unwrap();
    }
    append(&mut log, &["last".into()], "value", time);
}

fn file(dir: &Path, topic: &str, name: &str) -> std::path::PathBuf {
    dir.join(format!("{topic}-0")).join(name)
}

fn compacted(dir: &Path, topic: &str) -> bool {
    file(dir, topic, "compacted").exists()
}

const FIRST_SEGMENT: &str = "00000000000000000000.log";

async fn wait_for(what: &str, mut happened: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !happened() {
        assert!(Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether a pass has gone over all that is sealed and is over, in a partition whose
/// segment being written holds one record. `compacted` appears before the first swap.
fn passed(dir: &Path, topic: &str, partition: &Partition) -> bool {
    let sealed = partition.log.lock().unwrap().log_end_offset() - 1;
    std::fs::read_to_string(file(dir, topic, "compacted")).is_ok_and(|upto| upto == sealed.to_string())
        && partition.due(now_ms()).unwrap().is_none()
}

/// Every file of a partition, with its contents and when it was last changed.
fn files(dir: &Path, topic: &str) -> BTreeMap<String, (Vec<u8>, std::time::SystemTime)> {
    std::fs::read_dir(dir.join(format!("{topic}-0")))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let changed = entry.metadata().unwrap().modified().unwrap();
            let name = entry.file_name().into_string().unwrap();
            (name, (std::fs::read(entry.path()).unwrap(), changed))
        })
        .collect()
}

#[test]
fn the_largest_share_that_waits_is_compacted_first_and_only_compacted_topics() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(config(dir.path())).unwrap();
    // Sizes of the values set the share that waits: none compacted yet is all of it, so
    // compact first and add more afterwards.
    let shares = [("some", 100), ("most", 2_000), ("little", 1)];
    for (name, more) in shares {
        let partition = topic(
            &broker,
            name,
            &[("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "0")],
        );
        twice(&partition, now_ms());
        partition.compact(now_ms(), &AtomicBool::new(false)).unwrap();
        let mut log = partition.log.lock().unwrap();
        append(&mut log, &["c".into()], &"x".repeat(more), now_ms());
        log.roll().unwrap();
        append(&mut log, &["d".into()], "value", now_ms());
    }
    twice(&topic(&broker, "plain", &[]), now_ms());
    twice(&topic(&broker, "neither", &[("cleanup.policy", "")]), now_ms());
    twice(&topic(&broker, "deleted", &[("cleanup.policy", "delete")]), now_ms());
    let due = broker.due_for_compaction(&mut Failures::default());
    let names: Vec<&str> = due.iter().map(|(topic, _)| topic.name.as_str()).collect();
    assert_eq!(names, ["most", "some", "little"]);
}

/// A failure that stays is said once.
#[test]
fn a_failure_is_logged_when_it_first_happens_and_when_it_changes() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(config(dir.path())).unwrap();
    broker.topics.create("t", 2, BTreeMap::new()).unwrap().unwrap();
    let t = broker.topics.get("t").unwrap();
    let mut failures = Failures::default();
    let full = anyhow::anyhow!("disk full");
    assert!(failures.failed(&t, 0, &full));
    assert!(!failures.failed(&t, 0, &full));
    assert!(failures.failed(&t, 1, &full));
    assert!(failures.failed(&t, 0, &anyhow::anyhow!("something else")));
    failures.over(&t, 0);
    assert!(failures.failed(&t, 0, &full));
}

#[tokio::test]
async fn an_idle_compacted_topic_settles_and_a_plain_one_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let broker = running.broker.clone();
    // Due whenever anything at all waits.
    let eager = topic(
        &broker,
        "t",
        &[
            ("cleanup.policy", "compact"),
            ("min.cleanable.dirty.ratio", "0"),
            ("max.compaction.lag.ms", "1"),
        ],
    );
    twice(
        &topic(&broker, "plain", &[("min.cleanable.dirty.ratio", "0")]),
        now_ms() - 1_000,
    );
    twice(&eager, now_ms() - 1_000);
    wait_for("a pass", || passed(dir.path(), "t", &eager)).await;
    let settled = files(dir.path(), "t");
    tokio::time::sleep(10 * TICK).await;
    assert_eq!(files(dir.path(), "t"), settled, "a file changed with nothing to do");
    assert_eq!(eager.due(now_ms()).unwrap(), None);
    assert!(!compacted(dir.path(), "plain"), "a topic that is not compacted was");
    running.shutdown().await;
}

#[tokio::test]
async fn an_unfinished_swap_is_finished_when_nothing_else_is_due() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = config(dir.path());
    config.compaction_check_interval = Duration::from_secs(1);
    let running = crate::start(config).await.unwrap();
    let broker = running.broker.clone();
    let list = file(dir.path(), "t", "00000000000000000000.replaces");
    // Fail each file operation of a pass in turn until one leaves a swap to finish. A
    // ratio of 1 means the task never finds this topic due by what waits.
    let left = (1..60).find(|&n| {
        broker.topics.delete("t").unwrap();
        let settings = [("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "1")];
        let partition = topic(&broker, "t", &settings);
        twice(&partition, now_ms());
        fault::fail_at(n, true);
        let failed = partition.compact(now_ms(), &AtomicBool::new(false)).is_err();
        fault::clear();
        failed && list.exists() && !file(dir.path(), "t", "00000000000000000000.cleaned").exists()
    });
    assert!(left.is_some(), "no failure left a swap past its rename");
    wait_for("the swap to be finished", || !list.exists()).await;
    running.shutdown().await;
}

#[tokio::test]
async fn a_damaged_partition_keeps_its_retention_and_holds_no_other_back() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let broker = running.broker.clone();
    let both = [
        ("cleanup.policy", "compact,delete"),
        ("min.cleanable.dirty.ratio", "0"),
        ("retention.ms", "3000"),
    ];
    let damaged = topic(&broker, "damaged", &both);
    let sound = topic(
        &broker,
        "sound",
        &[("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "0")],
    );
    {
        let mut log = damaged.log.lock().unwrap();
        append(&mut log, &["a".into()], "value", now_ms());
        log.roll().unwrap();
        append(&mut log, &["b".into()], "value", now_ms());
        // The last byte of the sealed segment, which its checksum covers.
        let segment = file(dir.path(), "damaged", FIRST_SEGMENT);
        let mut bytes = std::fs::read(&segment).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        std::fs::write(&segment, bytes).unwrap();
    }
    twice(&sound, now_ms());
    wait_for("the sound one", || compacted(dir.path(), "sound")).await;
    wait_for("the damaged one to be left", || {
        damaged.due(now_ms()).unwrap().is_none()
    })
    .await;
    assert!(!compacted(dir.path(), "damaged"));
    assert_eq!(damaged.log.lock().unwrap().log_start_offset(), 0);
    wait_for("retention", || damaged.log.lock().unwrap().log_start_offset() == 1).await;
    running.shutdown().await;
}

#[tokio::test]
async fn a_pass_that_keeps_failing_is_tried_again_and_keeps_its_retention() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let broker = running.broker.clone();
    // A directory where the copy goes fails every pass, as a full disk would.
    let obstruct = |name: &str, list: &[(&str, &str)]| {
        let partition = topic(&broker, name, list);
        let copy = file(dir.path(), name, "00000000000000000000.cleaned");
        std::fs::create_dir(&copy).unwrap();
        twice(&partition, now_ms());
        (partition, copy)
    };
    let both = [
        ("cleanup.policy", "compact,delete"),
        ("min.cleanable.dirty.ratio", "0"),
        ("retention.ms", "3000"),
    ];
    let (expiring, _) = obstruct("expiring", &both);
    let (_, copy) = obstruct(
        "mended",
        &[("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "0")],
    );
    tokio::time::sleep(10 * TICK).await;
    assert!(!compacted(dir.path(), "expiring") && !compacted(dir.path(), "mended"));
    wait_for("retention", || expiring.log.lock().unwrap().log_start_offset() > 0).await;
    std::fs::remove_dir(copy).unwrap();
    wait_for("another try", || compacted(dir.path(), "mended")).await;
    running.shutdown().await;
}

#[test]
fn a_partition_that_keeps_failing_stops_being_logged() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(config(dir.path())).unwrap();
    let partition = topic(
        &broker,
        "t",
        &[("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "0")],
    );
    // A directory where the copy goes fails the pass, and the removal that undoes it.
    std::fs::create_dir(file(dir.path(), "t", "00000000000000000000.cleaned")).unwrap();
    twice(&partition, now_ms());
    let t = broker.topics.get("t").unwrap();
    let mut failures = Failures::default();
    let mut rounds = || {
        logged(|| {
            for _ in 0..5 {
                let pass = broker.compact(&t, 0);
                failures.record(&t, 0, pass);
            }
        })
    };
    let first = rounds();
    let errors = first.lines().filter(|l| l.contains("ERROR")).count();
    assert!((1..=2).contains(&errors), "{first}");
    assert!(first.contains("undoing the swap"), "{first}");
    let later = rounds();
    assert!(!later.contains("ERROR"), "{later}");
}

/// A pass that panics is a bug, and the other partitions still need their turns.
#[test]
fn a_pass_that_panics_does_not_end_the_task() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(config(dir.path())).unwrap();
    let partition = topic(
        &broker,
        "t",
        &[("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "0")],
    );
    twice(&partition, now_ms());
    drop((partition, broker));
    let panicked = Arc::new(AtomicBool::new(false));
    let once = panicked.clone();
    // The first time a pass asks for the partition's lock, before it has it.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            let once = once.clone();
            fault::watch(move |event| {
                if event == fault::Event::Lock && !once.swap(true, Ordering::SeqCst) {
                    panic!("a pass that panics, for this test");
                }
            });
        })
        .build()
        .unwrap();
    runtime.block_on(async {
        let running = crate::start(config(dir.path())).await.unwrap();
        wait_for("a later round", || compacted(dir.path(), "t")).await;
        running.shutdown().await;
    });
    assert!(panicked.load(Ordering::SeqCst), "nothing panicked");
}

#[tokio::test]
async fn a_partition_that_stays_due_and_fails_does_not_end_the_round() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let broker = running.broker.clone();
    let eager = [("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "0")];
    // Topics are looked at by name. So a round that finds what is added to this one
    // below, looks at the failing one after it, and finds that due too.
    let sound = topic(&broker, "a-sound", &eager);
    twice(&sound, now_ms());
    wait_for("the sound one", || passed(dir.path(), "a-sound", &sound)).await;
    // Its pass fails every time, and leaves a swap that keeps it due.
    let failing = topic(&broker, "failing", &eager);
    std::fs::create_dir(file(dir.path(), "failing", "00000000000000000000.cleaned")).unwrap();
    twice(&failing, now_ms());
    // All of the failing one waits and only part of the sound one, so it comes first.
    let progress = file(dir.path(), "a-sound", "compacted");
    let before = std::fs::read(&progress).unwrap();
    {
        let mut log = sound.log.lock().unwrap();
        append(&mut log, &["c".into()], "value", now_ms());
        log.roll().unwrap();
        append(&mut log, &["last".into()], "value", now_ms());
    }
    wait_for("the sound one again", || std::fs::read(&progress).unwrap() != before).await;
    running.shutdown().await;
}

/// A panic in a pass that held the partition's lock leaves the lock unusable. It is a
/// bug, and the other partitions still need compaction and retention.
#[tokio::test]
async fn a_partition_that_a_panic_left_locked_holds_no_other_back() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let broker = running.broker.clone();
    // Topics are visited by name, so this one is first.
    let broken = topic(&broker, "a-broken", &[("cleanup.policy", "compact,delete")]);
    std::thread::spawn(move || {
        let _log = broken.log.lock().unwrap();
        panic!("a panic under the partition's lock, for this test");
    })
    .join()
    .unwrap_err();
    let sound = topic(
        &broker,
        "sound",
        &[("cleanup.policy", "compact"), ("min.cleanable.dirty.ratio", "0")],
    );
    twice(&sound, now_ms());
    let expiring = topic(&broker, "x-expiring", &[("retention.ms", "2000")]);
    {
        let mut log = expiring.log.lock().unwrap();
        append(&mut log, &["a".into()], "value", now_ms() - 2_000);
        log.roll().unwrap();
    }
    wait_for("the sound one", || compacted(dir.path(), "sound")).await;
    wait_for("retention", || expiring.log.lock().unwrap().log_start_offset() > 0).await;
    // Shutdown flushes every partition, which the broken one cannot take.
    drop(running);
}

#[test]
fn the_compaction_settings_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(config(dir.path())).unwrap();
    topic(
        &broker,
        "set",
        &[
            ("cleanup.policy", "compact,delete"),
            ("min.cleanable.dirty.ratio", "0.25"),
            ("delete.retention.ms", "11"),
            ("min.compaction.lag.ms", "12"),
            ("max.compaction.lag.ms", "13"),
        ],
    );
    topic(&broker, "kept", &[("cleanup.policy", "")]);
    drop(broker);
    let broker = Broker::open(config(dir.path())).unwrap();
    let of = |name: &str| {
        let partition = broker.topics.get(name).unwrap().partitions[0].clone();
        let c = partition.log.lock().unwrap().config().clone();
        (
            c.compact,
            c.delete,
            c.min_cleanable_dirty_ratio,
            c.delete_retention_ms,
            c.min_compaction_lag_ms,
            c.max_compaction_lag_ms,
        )
    };
    assert_eq!(of("set"), (true, true, 0.25, 11, 12, 13));
    let kept = of("kept");
    assert_eq!((kept.0, kept.1), (false, false));
}

/// Enough keys, over and over, for a pass to take a while.
fn large(partition: &Partition) {
    let mut log = partition.log.lock().unwrap();
    let value = "v".repeat(100);
    for batch in 0..2_000 {
        let keys: Vec<String> = (0..100)
            .map(|i| format!("key-{}", (batch * 100 + i) % 50_000))
            .collect();
        append(&mut log, &keys, &value, now_ms());
    }
    log.roll().unwrap();
    append(&mut log, &["last".into()], "value", now_ms());
}

const LARGE: [(&str, &str); 2] = [("cleanup.policy", "compact"), ("segment.bytes", "4000000")];

fn copying(dir: &Path, topic: &str) -> bool {
    std::fs::read_dir(dir.join(format!("{topic}-0"))).is_ok_and(|files| {
        files
            .filter_map(|f| f.ok())
            .any(|f| f.path().extension().is_some_and(|e| e == "cleaned"))
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_in_the_middle_of_a_large_pass_is_quick() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let partition = topic(&running.broker, "big", &LARGE);
    large(&partition);
    wait_for("the copy", || copying(dir.path(), "big")).await;
    let asked = Instant::now();
    running.shutdown().await;
    assert!(asked.elapsed() < Duration::from_secs(5), "{:?}", asked.elapsed());
    // The pass was cut short, and left nothing behind.
    assert_eq!(partition.log.lock().unwrap().log_start_offset(), 0);
    assert!(!copying(dir.path(), "big"));
    assert_ne!(
        std::fs::read_to_string(file(dir.path(), "big", "compacted")).unwrap_or_else(|_| "0".into()),
        "200000",
        "the pass ran to its end"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn topics_are_made_and_deleted_during_a_pass() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let broker = running.broker.clone();
    topic(&broker, "other", &[]);
    large(&topic(&broker, "big", &LARGE));
    wait_for("the copy", || copying(dir.path(), "big")).await;
    topic(&broker, "new", &[]);
    assert!(broker.topics.delete("other").unwrap().is_some());
    assert!(
        copying(dir.path(), "big"),
        "the pass was over too soon to show anything"
    );
    assert!(broker.topics.delete("big").unwrap().is_some());
    tokio::time::sleep(10 * TICK).await;
    assert!(!dir.path().join("big-0").exists(), "a file came back after the delete");
    // A new topic of the name is its own.
    let again = topic(&broker, "big", &LARGE);
    assert_eq!(again.log.lock().unwrap().log_end_offset(), 0);
    assert!(!compacted(dir.path(), "big"));
    running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn retention_runs_between_two_partitions_of_a_long_round() {
    let dir = tempfile::tempdir().unwrap();
    let running = crate::start(config(dir.path())).await.unwrap();
    let broker = running.broker.clone();
    let old = topic(&broker, "old", &[("retention.ms", "2000")]);
    let topics: Vec<String> = (0..4).map(|i| format!("big-{i}")).collect();
    let partitions: Vec<Arc<Partition>> = topics.iter().map(|name| topic(&broker, name, &LARGE)).collect();
    for partition in &partitions {
        large(partition);
    }
    // It expires while the round is under way.
    wait_for("a round", || topics.iter().any(|t| copying(dir.path(), t))).await;
    {
        let mut log = old.log.lock().unwrap();
        append(&mut log, &["a".into()], "value", now_ms() - 2_000);
        log.roll().unwrap();
    }
    wait_for("retention", || old.log.lock().unwrap().log_start_offset() > 0).await;
    let done = topics.iter().filter(|t| compacted(dir.path(), t)).count();
    assert!(done < topics.len(), "retention waited for the round to end");
    running.shutdown().await;
}
