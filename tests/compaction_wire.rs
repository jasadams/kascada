//! What a broker does with compacted topics: every row of the first table in
//! docs/compaction.md, at the lowest and highest version of each request that Kascada
//! offers. The expected answers are Apache Kafka 4.4.0's.

mod support;

use kafka_protocol::ResponseError::*;
use kafka_protocol::messages::ProduceResponse;
use kafka_protocol::messages::produce_response::PartitionProduceResponse;
use kafka_protocol::records::Compression;
use std::time::{Duration, Instant};
use support::under_test::{Broker, unique};
use support::wire::{Client, Keyed, NO_PID, PATIENCE, Pid, error_name, keyed_batch};
use tokio::io::AsyncReadExt;

#[derive(Clone, Copy, Debug)]
struct Versions {
    create: i16,
    produce: i16,
    fetch: i16,
    list: i16,
}

const LOWEST: Versions = Versions {
    create: 2,
    produce: 3,
    fetch: 4,
    list: 1,
};
const HIGHEST: Versions = Versions {
    create: 7,
    produce: 9,
    fetch: 12,
    list: 6,
};
const BOTH: [Versions; 2] = [LOWEST, HIGHEST];

/// A topic whose segments are sealed after a second, and which is compacted as soon as
/// anything is sealed.
const EAGER: [(&str, Option<&str>); 3] = [
    ("cleanup.policy", Some("compact")),
    ("segment.ms", Some("1000")),
    ("min.cleanable.dirty.ratio", Some("0.01")),
];

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

type Settings<'a> = [(&'a str, Option<&'a str>)];

/// Ask to create a topic with these settings, and again without creating it. Both must
/// answer the same: the error and its message, or success.
async fn answer(client: &mut Client, v: Versions, settings: &Settings<'_>) -> (String, Option<String>) {
    let mut answers = Vec::new();
    for validate_only in [true, false] {
        let r = client
            .create_with(v.create, &unique("settings"), settings, validate_only)
            .await;
        let message = (r.error_code != 0).then(|| r.error_message.map(|m| m.to_string()));
        answers.push((error_name(r.error_code), message.flatten()));
    }
    assert_eq!(answers[0], answers[1], "validate-only differs for {settings:?}");
    answers.remove(0)
}

async fn accepted(client: &mut Client, v: Versions, settings: &Settings<'_>) {
    assert_eq!(
        answer(client, v, settings).await,
        ("OK".into(), None),
        "{v:?} {settings:?}"
    );
}

async fn refused(client: &mut Client, v: Versions, settings: &Settings<'_>, message: &str) {
    let expected = ("InvalidConfig".to_string(), Some(message.to_string()));
    assert_eq!(answer(client, v, settings).await, expected, "{v:?} {settings:?}");
}

#[tokio::test]
async fn the_cleanup_policies_are_kafkas() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let policy = |value| [("cleanup.policy", Some(value))];
    let one_of = |value: &str| {
        format!("Invalid value {value} for configuration cleanup.policy: String must be one of: compact, delete")
    };
    for v in BOTH {
        for value in [
            "compact",
            "delete",
            "compact,delete",
            "delete,compact",
            "",
            "  ",
            "compact,compact",
            " compact , delete ",
            "compact, delete",
        ] {
            accepted(&mut client, v, &policy(value)).await;
        }
        for (value, bad) in [
            ("none", "none"),
            ("Compact", "Compact"),
            ("bogus", "bogus"),
            ("compact,bogus", "bogus"),
        ] {
            refused(&mut client, v, &policy(value), &one_of(bad)).await;
        }
        for value in ["compact,", ",compact", "compact,,delete", ","] {
            let message = "Configuration 'cleanup.policy' values must not be empty.";
            refused(&mut client, v, &policy(value), message).await;
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn the_dirty_ratio_is_from_0_to_1() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let ratio = |value| {
        [
            ("cleanup.policy", Some("compact")),
            ("min.cleanable.dirty.ratio", Some(value)),
        ]
    };
    let invalid =
        |value: &str, why: &str| format!("Invalid value {value} for configuration min.cleanable.dirty.ratio: {why}");
    for v in BOTH {
        for value in [
            "0",
            "1",
            "0.5",
            " 0.5 ",
            "+0.5",
            "5e-1",
            ".5",
            "1.",
            "-0.0",
            "NaN",
            "0.5d",
            "0x1p-1",
            "0X.8P0d",
            "0x0p99999999999",
        ] {
            accepted(&mut client, v, &ratio(value)).await;
        }
        for (value, printed) in [("1.1", "1.1"), ("2", "2.0"), ("0x1.8p0", "1.5")] {
            let message = invalid(printed, "Value must be no more than 1");
            refused(&mut client, v, &ratio(value), &message).await;
        }
        refused(
            &mut client,
            v,
            &ratio("-0.1"),
            &invalid("-0.1", "Value must be at least 0"),
        )
        .await;
        refused(
            &mut client,
            v,
            &ratio("Infinity"),
            &invalid("Infinity", "Value must be no more than 1"),
        )
        .await;
        for value in ["x", "inf", "", "0x1", "0xp1", "0x1p", "1p1"] {
            refused(
                &mut client,
                v,
                &ratio(value),
                &invalid(value, "Not a number of type DOUBLE"),
            )
            .await;
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn the_times_have_kafkas_limits() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        for (name, least) in [
            ("delete.retention.ms", 0),
            ("min.compaction.lag.ms", 0),
            ("max.compaction.lag.ms", 1),
        ] {
            let least_text = least.to_string();
            let below = (least - 1).to_string();
            let setting = |value| [(name, Some(value))];
            let invalid = |value: &str, why: &str| format!("Invalid value {value} for configuration {name}: {why}");
            for value in [&least_text, " 5 ", "+5", "9223372036854775807"] {
                accepted(&mut client, v, &setting(value)).await;
            }
            let message = invalid(&below, &format!("Value must be at least {least}"));
            refused(&mut client, v, &setting(&below), &message).await;
            for value in ["x", "1.5", "", "9223372036854775808"] {
                refused(
                    &mut client,
                    v,
                    &setting(value),
                    &invalid(value, "Not a number of type LONG"),
                )
                .await;
            }
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn the_minimum_lag_may_not_be_above_the_maximum() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let lags = |min, max, policy| {
        [
            ("min.compaction.lag.ms", Some(min)),
            ("max.compaction.lag.ms", Some(max)),
            ("cleanup.policy", Some(policy)),
        ]
    };
    for v in BOTH {
        for policy in ["compact", "delete"] {
            accepted(&mut client, v, &lags("10", "10", policy)).await;
            let message = "conflict topic config setting min.compaction.lag.ms (10) > max.compaction.lag.ms (9)";
            refused(&mut client, v, &lags("10", "9", policy), message).await;
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn the_settings_are_accepted_on_a_topic_that_is_not_compacted() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        for policy in [None, Some("delete"), Some("")] {
            let mut settings = vec![
                ("min.cleanable.dirty.ratio", Some("0.1")),
                ("delete.retention.ms", Some("100")),
                ("min.compaction.lag.ms", Some("1")),
                ("max.compaction.lag.ms", Some("1000")),
            ];
            settings.extend(policy.map(|p| ("cleanup.policy", Some(p))));
            accepted(&mut client, v, &settings).await;
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_setting_with_no_value_is_refused() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        for name in ["cleanup.policy", "delete.retention.ms", "retention.ms"] {
            let message = format!("Null value not supported for topic configs: {name}");
            refused(&mut client, v, &[(name, None)], &message).await;
        }
    }
    broker.stop().await;
}

// Producing.

const KEYLESS: &str = "Compacted topic cannot accept message without key in topic partition";

async fn topic(client: &mut Client, v: Versions, settings: &Settings<'_>) -> String {
    let name = unique("topic");
    let created = client.create_with(v.create, &name, settings, false).await;
    assert_eq!(error_name(created.error_code), "OK", "{settings:?}");
    name
}

/// Produce, and return the answers in the order of `records`, which each name a topic
/// of their own. A broker may answer in another order.
async fn produce(
    client: &mut Client,
    v: Versions,
    records: &[(&str, i32, bytes::Bytes)],
) -> Vec<PartitionProduceResponse> {
    let answer = client.produce_to(v.produce, -1, None, records).await;
    let mut answer: ProduceResponse = answer.expect("broker closed the connection");
    records
        .iter()
        .map(|(topic, ..)| {
            let at = answer.responses.iter().position(|t| t.name.0.as_str() == *topic);
            answer
                .responses
                .remove(at.expect("no answer for a topic"))
                .partition_responses
                .remove(0)
        })
        .collect()
}

async fn end_of(client: &mut Client, v: Versions, topic: &str) -> i64 {
    let (code, end) = client.list_offset(v.list, topic, 0, -1, 0).await;
    assert_eq!(code, 0);
    end
}

fn plain(records: &[Keyed]) -> bytes::Bytes {
    keyed_batch(NO_PID, -1, false, Compression::None, records)
}

#[track_caller]
fn assert_keyless(answer: &PartitionProduceResponse, v: Versions, topic: &str, indexes: &[i32]) {
    assert_eq!(error_name(answer.error_code), "InvalidRecord", "{v:?}");
    assert_eq!((answer.base_offset, answer.log_append_time_ms), (-1, -1), "{v:?}");
    // The response carries where the log starts from version 5.
    assert_eq!(answer.log_start_offset, if v.produce >= 5 { 0 } else { -1 }, "{v:?}");
    let message = format!("{KEYLESS} {topic}-0");
    let errors: Vec<_> = answer
        .record_errors
        .iter()
        .map(|e| {
            (
                e.batch_index,
                e.batch_index_error_message.as_ref().map(|m| m.to_string()),
            )
        })
        .collect();
    if v.produce < 8 {
        assert_eq!((errors.len(), &answer.error_message), (0, &None), "{v:?}");
        return;
    }
    let expected: Vec<_> = indexes.iter().map(|&i| (i, Some(message.clone()))).collect();
    assert_eq!(errors, expected, "{v:?}");
    let shown: Vec<String> = indexes
        .iter()
        .take(3)
        .map(|i| format!("RecordError(batchIndex={i}, message='{message}')"))
        .collect();
    let all = format!(
        "One or more records have been rejected due to {} record errors in total, and only showing the first \
         three errors at most: [{}]",
        indexes.len(),
        shown.join(", ")
    );
    assert_eq!(answer.error_message.as_ref().map(|m| m.to_string()), Some(all), "{v:?}");
}

#[tokio::test]
async fn a_batch_with_a_record_without_a_key_is_refused_whole() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        for policy in ["compact", "compact,delete"] {
            let compacted = topic(&mut client, v, &[("cleanup.policy", Some(policy))]).await;
            let other = topic(&mut client, v, &[]).await;
            let t = now();
            let mixed = plain(&[
                (Some("a"), Some("1"), t),
                (None, Some("2"), t),
                (Some(""), Some("3"), t),
            ]);
            // The others in the request are written.
            let answers = produce(
                &mut client,
                v,
                &[(&compacted, 0, mixed), (&other, 0, plain(&[(None, Some("1"), t)]))],
            )
            .await;
            assert_keyless(&answers[0], v, &compacted, &[1]);
            assert_eq!(error_name(answers[1].error_code), "OK");
            assert_eq!(end_of(&mut client, v, &compacted).await, 0, "nothing is written");
            assert_eq!(end_of(&mut client, v, &other).await, 1);
            // Every one is named, whatever the codec. A delete without a key is one too.
            let many: Vec<Keyed> = (0..10)
                .map(|i| ((i % 2 != 0).then_some("k"), (i != 4).then_some("v"), t))
                .collect();
            // Apache Kafka takes zstd only from version 7.
            let mut codecs = vec![Compression::Gzip, Compression::Snappy, Compression::Lz4];
            if v.produce >= 7 {
                codecs.push(Compression::Zstd);
            }
            for codec in codecs {
                let records = keyed_batch(NO_PID, -1, false, codec, &many);
                let answers = produce(&mut client, v, &[(&compacted, 0, records)]).await;
                assert_keyless(&answers[0], v, &compacted, &[0, 2, 4, 6, 8]);
            }
            // An empty key is a key.
            let answers = produce(&mut client, v, &[(&compacted, 0, plain(&[(Some(""), Some("3"), t)]))]).await;
            assert_eq!(
                (error_name(answers[0].error_code), answers[0].base_offset),
                ("OK".into(), 0),
                "{v:?}"
            );
        }
        // The empty policy does not compact.
        let kept = topic(&mut client, v, &[("cleanup.policy", Some(""))]).await;
        let answers = produce(&mut client, v, &[(&kept, 0, plain(&[(None, Some("1"), now())]))]).await;
        assert_eq!(error_name(answers[0].error_code), "OK", "{v:?}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_refused_batch_moves_no_sequence_and_is_checked_before_it() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let compacted = topic(&mut client, v, &[("cleanup.policy", Some("compact"))]).await;
        let pid = client.init_idempotent_when_ready().await;
        let batch = |key, sequence| keyed_batch(pid, sequence, false, Compression::None, &[(key, Some("1"), now())]);
        for sequence in [0, 9] {
            let answers = produce(&mut client, v, &[(&compacted, 0, batch(None, sequence))]).await;
            assert_keyless(&answers[0], v, &compacted, &[0]);
        }
        let answers = produce(&mut client, v, &[(&compacted, 0, batch(Some("a"), 0))]).await;
        assert_eq!(
            (error_name(answers[0].error_code), answers[0].base_offset),
            ("OK".into(), 0),
            "{v:?}"
        );
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_batch_too_large_and_without_a_key_is_too_large() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let small = topic(
            &mut client,
            v,
            &[("cleanup.policy", Some("compact")), ("max.message.bytes", Some("200"))],
        )
        .await;
        let big = "x".repeat(400);
        let answers = produce(&mut client, v, &[(&small, 0, plain(&[(None, Some(&big), now())]))]).await;
        assert_eq!(error_name(answers[0].error_code), "MessageTooLarge", "{v:?}");
    }
    broker.stop().await;
}

/// A batch changed after it was made, with its checksum made right again.
fn damaged(change: impl Fn(&mut Vec<u8>)) -> bytes::Bytes {
    let mut batch = plain(&[(Some("a"), Some("1"), now())]).to_vec();
    change(&mut batch);
    let crc = crc32c::crc32c(&batch[21..]);
    batch[17..21].copy_from_slice(&crc.to_be_bytes());
    batch.into()
}

#[tokio::test]
async fn records_that_cannot_be_unpacked_are_refused() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    let gzip = damaged(|b| b[22] = 1);
    let garbage = damaged(|b| b[61..].fill(0xff));
    // It says it holds three records and holds one.
    let short = damaged(|b| {
        b[23..27].copy_from_slice(&2i32.to_be_bytes());
        b[57..61].copy_from_slice(&3i32.to_be_bytes());
    });
    for v in BOTH {
        let compacted = topic(&mut client, v, &[("cleanup.policy", Some("compact"))]).await;
        for (records, expected) in [
            (&gzip, UnknownServerError),
            (&garbage, UnknownServerError),
            (&short, InvalidRecord),
        ] {
            let answers = produce(&mut client, v, &[(&compacted, 0, records.clone())]).await;
            assert_eq!(error_name(answers[0].error_code), error_name(expected.code()), "{v:?}");
        }
        assert_eq!(end_of(&mut client, v, &compacted).await, 0);
    }
    broker.stop().await;
}

/// Whether the broker has closed this connection, which it does soon if it will.
async fn closed(client: &mut Client) -> bool {
    let mut byte = [0; 1];
    let read = tokio::time::timeout(Duration::from_secs(20), client.stream.read(&mut byte));
    matches!(read.await, Ok(Ok(0)) | Ok(Err(_)))
}

#[tokio::test]
async fn a_produce_with_acks_0_that_fails_closes_the_connection() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let compacted = topic(&mut client, v, &[("cleanup.policy", Some("compact"))]).await;
        let other = topic(&mut client, v, &[]).await;
        let t = now();
        let keyed = plain(&[(Some("a"), Some("1"), t)]);
        let keyless = plain(&[(None, Some("1"), t)]);
        for (bad, partition) in [(compacted.as_str(), 0), (other.as_str(), 7)] {
            let mut quiet = broker.client().await;
            // An answer to an earlier request is sent before the connection closes.
            let mut earlier = kafka_protocol::messages::MetadataRequest::default();
            earlier.topics = Some(Vec::new());
            quiet.write(5, earlier).await.unwrap();
            let both = [(other.as_str(), 0, keyed.clone()), (bad, partition, keyless.clone())];
            quiet.produce_to(v.produce, 0, None, &both).await;
            // The answer to the first request, whose correlation ID comes first.
            let length = quiet.stream.read_i32().await.unwrap();
            let mut answer = vec![0; length as usize];
            quiet.stream.read_exact(&mut answer).await.unwrap();
            assert_eq!(answer[..4], 1i32.to_be_bytes(), "{v:?}");
            assert!(closed(&mut quiet).await, "{v:?} {bad}");
        }
        // What the other partition was sent is written.
        let deadline = Instant::now() + PATIENCE;
        while end_of(&mut client, v, &other).await < 2 {
            assert!(Instant::now() < deadline, "{v:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        // One that succeeds leaves the connection open.
        let mut quiet = broker.client().await;
        quiet.produce_to(v.produce, 0, None, &[(&compacted, 0, keyed)]).await;
        assert_eq!(end_of(&mut quiet, v, &compacted).await, 1, "{v:?}");
    }
    broker.stop().await;
}

// What is read of a compacted topic.

#[derive(Debug, Clone, PartialEq, Eq)]
struct Read {
    offset: i64,
    key: String,
    value: Option<String>,
}

fn record(offset: i64, key: &str, value: Option<&str>) -> Read {
    Read {
        offset,
        key: key.into(),
        value: value.map(Into::into),
    }
}

/// Everything from `offset` on, as the Java client shows it: a committed reader
/// (isolation 1) leaves out what an aborted transaction wrote.
async fn read(client: &mut Client, v: Versions, topic: &str, mut offset: i64, isolation: i8) -> Vec<Read> {
    let text = |b: bytes::Bytes| String::from_utf8(b.to_vec()).unwrap();
    let mut out = Vec::new();
    loop {
        let answer = client.fetch_partition(v.fetch, topic, 0, offset, isolation).await;
        let answer = answer.expect("broker closed the connection");
        let records = answer.records.unwrap_or_default();
        let aborted: Vec<(i64, i64)> = answer
            .aborted_transactions
            .iter()
            .flatten()
            .map(|a| (a.producer_id.0, a.first_offset))
            .collect();
        let mut at = 0;
        let mut dropping = std::collections::HashSet::new();
        let before = offset;
        while at < records.len() {
            let header = kascada::batch::parse_header(&records[at..]).unwrap();
            let batch = &records[at..at + header.size];
            at += header.size;
            offset = header.last_offset() + 1;
            dropping.extend(
                aborted
                    .iter()
                    .filter(|a| a.0 == header.producer_id && a.1 <= header.last_offset() && a.1 >= header.base_offset)
                    .map(|a| a.0),
            );
            if header.is_control() {
                dropping.remove(&header.producer_id);
                continue;
            }
            if header.is_transactional() && dropping.contains(&header.producer_id) {
                continue;
            }
            // A fetch from inside a batch returns the whole of it.
            out.extend(
                support::compacted::decode(batch)
                    .into_iter()
                    .filter(|r| r.offset >= before)
                    .map(|r| Read {
                        offset: r.offset,
                        key: text(r.key.unwrap()),
                        value: r.value.map(text),
                    }),
            );
        }
        if offset == before {
            return out;
        }
    }
}

/// Read until the records are these.
async fn settles(client: &mut Client, v: Versions, topic: &str, isolation: i8, expected: &[Read]) {
    let deadline = Instant::now() + PATIENCE;
    loop {
        let got = read(client, v, topic, 0, isolation).await;
        if got == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{v:?}: {got:?}, not {expected:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Write each record as a batch of its own, at consecutive times.
async fn write(client: &mut Client, v: Versions, topic: &str, records: &[(&str, Option<&str>, i64)]) {
    for &(key, value, time) in records {
        let answers = produce(client, v, &[(topic, 0, plain(&[(Some(key), value, time)]))]).await;
        assert_eq!(error_name(answers[0].error_code), "OK");
    }
}

/// Write a record once the segment being written is old enough to be sealed by it.
async fn roll(client: &mut Client, v: Versions, topic: &str, value: &str) {
    tokio::time::sleep(Duration::from_millis(1200)).await;
    write(client, v, topic, &[("roll", Some(value), now())]).await;
}

#[tokio::test]
async fn offsets_stay_and_gaps_are_read_across() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let name = topic(&mut client, v, &EAGER).await;
        let t = now() - 10_000;
        write(
            &mut client,
            v,
            &name,
            &[
                ("a", Some("1"), t),
                ("b", Some("1"), t + 100),
                ("a", Some("2"), t + 200),
                ("b", Some("2"), t + 300),
                ("c", Some("1"), t + 400),
            ],
        )
        .await;
        roll(&mut client, v, &name, "x").await;
        let left = [
            record(2, "a", Some("2")),
            record(3, "b", Some("2")),
            record(4, "c", Some("1")),
            record(5, "roll", Some("x")),
        ];
        settles(&mut client, v, &name, 0, &left).await;
        assert_eq!(client.list_offset(v.list, &name, 0, -2, 0).await, (0, 0), "{v:?}");
        assert_eq!(client.list_offset(v.list, &name, 0, -1, 0).await, (0, 6), "{v:?}");
        // An offset that is gone gives the next record that is left.
        for from in [0, 1, 2] {
            assert_eq!(read(&mut client, v, &name, from, 0).await, left, "{v:?} from {from}");
        }
        assert_eq!(read(&mut client, v, &name, 4, 0).await, left[2..], "{v:?}");
        // A time gives the first record left at or after it.
        for (time, offset) in [(t, 2), (t + 100, 2), (t + 250, 3), (t + 400, 4)] {
            assert_eq!(
                client.list_offset(v.list, &name, 0, time, 0).await,
                (0, offset),
                "{v:?}"
            );
        }
    }
    broker.stop().await;
}

#[tokio::test]
async fn a_delete_removes_its_key_and_goes_after_its_time() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let mut settings = EAGER.to_vec();
        settings.push(("delete.retention.ms", Some("3000")));
        let name = topic(&mut client, v, &settings).await;
        let t = now() - 5_000;
        write(
            &mut client,
            v,
            &name,
            &[("a", Some("1"), t), ("b", Some("1"), t), ("a", None, t)],
        )
        .await;
        roll(&mut client, v, &name, "x").await;
        let with_delete = [
            record(1, "b", Some("1")),
            record(2, "a", None),
            record(3, "roll", Some("x")),
        ];
        // It is compacted, and the delete stays readable.
        settles(&mut client, v, &name, 0, &with_delete).await;
        let reached = Instant::now();
        // With nothing new sealed there is no pass, so it stays after its time too.
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert_eq!(read(&mut client, v, &name, 0, 0).await, with_delete, "{v:?}");
        assert!(reached.elapsed() > Duration::from_secs(3));
        // The next pass removes it.
        roll(&mut client, v, &name, "y").await;
        roll(&mut client, v, &name, "z").await;
        let without = [
            record(1, "b", Some("1")),
            record(4, "roll", Some("y")),
            record(5, "roll", Some("z")),
        ];
        settles(&mut client, v, &name, 0, &without).await;
    }
    broker.stop().await;
}

/// A new transactional producer with `topic`'s partition in its transaction.
async fn open_transaction(client: &mut Client, topic: &str) -> (String, Pid) {
    let id = unique("txn");
    client.await_coordinator(&id).await;
    let (code, pid) = client.init(4, &id, 60_000, NO_PID).await;
    assert_eq!(code, 0);
    assert_eq!(client.add(3, &id, pid, topic, &[0]).await, 0);
    (id, pid)
}

async fn write_in(client: &mut Client, v: Versions, topic: &str, id: &str, pid: Pid, keys: &[&str]) {
    let records: Vec<Keyed> = keys.iter().map(|&k| (Some(k), Some("in"), now())).collect();
    let batch = keyed_batch(pid, 0, true, Compression::None, &records);
    let deadline = Instant::now() + PATIENCE;
    loop {
        let (code, _) = client.produce(v.produce, Some(id), topic, 0, batch.clone()).await;
        if code != NotEnoughReplicas.code() || Instant::now() > deadline {
            assert_eq!(error_name(code), "OK");
            return;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

#[tokio::test]
async fn the_records_of_an_aborted_transaction_are_removed() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let name = topic(&mut client, v, &EAGER).await;
        write(&mut client, v, &name, &[("a", Some("1"), now())]).await;
        let (id, pid) = open_transaction(&mut client, &name).await;
        // One key it shares with a committed record, and one it alone has.
        write_in(&mut client, v, &name, &id, pid, &["a", "only"]).await;
        assert_eq!(client.end(3, &id, pid, false).await, 0);
        client.await_stable(&name, 0, 4).await;
        roll(&mut client, v, &name, "x").await;
        let left = [record(0, "a", Some("1")), record(4, "roll", Some("x"))];
        settles(&mut client, v, &name, 0, &left).await;
        settles(&mut client, v, &name, 1, &left).await;
    }
    broker.stop().await;
}

#[tokio::test]
async fn nothing_from_an_open_transaction_on_is_compacted() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let name = topic(&mut client, v, &EAGER).await;
        write(
            &mut client,
            v,
            &name,
            &[("a", Some("1"), now()), ("a", Some("2"), now())],
        )
        .await;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let (id, pid) = open_transaction(&mut client, &name).await;
        write_in(&mut client, v, &name, &id, pid, &["t"]).await;
        write(
            &mut client,
            v,
            &name,
            &[("a", Some("3"), now()), ("a", Some("4"), now())],
        )
        .await;
        roll(&mut client, v, &name, "x").await;
        let held = [
            record(1, "a", Some("2")),
            record(2, "t", Some("in")),
            record(3, "a", Some("3")),
            record(4, "a", Some("4")),
            record(5, "roll", Some("x")),
        ];
        settles(&mut client, v, &name, 0, &held).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(read(&mut client, v, &name, 0, 0).await, held, "{v:?}");
        assert_eq!(client.end(3, &id, pid, true).await, 0);
        client.await_stable(&name, 0, 7).await;
        roll(&mut client, v, &name, "y").await;
        let done = [
            record(2, "t", Some("in")),
            record(4, "a", Some("4")),
            // The newer one is in the segment being written, which is not compacted.
            record(5, "roll", Some("x")),
            record(7, "roll", Some("y")),
        ];
        settles(&mut client, v, &name, 1, &done).await;
    }
    broker.stop().await;
}

#[tokio::test]
async fn the_maximum_lag_seals_at_the_next_write() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let settings = [
            ("cleanup.policy", Some("compact")),
            ("max.compaction.lag.ms", Some("2000")),
            ("min.cleanable.dirty.ratio", Some("1")),
        ];
        let name = topic(&mut client, v, &settings).await;
        let keys: Vec<_> = (0..4).map(|i| ("k", Some(["0", "1", "2", "3"][i]), now())).collect();
        write(&mut client, v, &name, &keys).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        let all: Vec<Read> = (0..4)
            .map(|i| record(i, "k", Some(["0", "1", "2", "3"][i as usize])))
            .collect();
        assert_eq!(read(&mut client, v, &name, 0, 0).await, all, "{v:?}");
        write(&mut client, v, &name, &[("k", Some("new"), now())]).await;
        settles(
            &mut client,
            v,
            &name,
            0,
            &[record(3, "k", Some("3")), record(4, "k", Some("new"))],
        )
        .await;
    }
    broker.stop().await;
}

/// The maximum lag goes by the time of a segment's first record, and one without a time
/// (-1, or 0) is never overdue.
#[tokio::test]
async fn a_record_without_a_time_is_never_overdue_for_compaction() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for (v, none) in BOTH.into_iter().flat_map(|v| [(v, -1), (v, 0)]) {
        let settings = [
            ("cleanup.policy", Some("compact")),
            ("max.compaction.lag.ms", Some("1000")),
            ("min.cleanable.dirty.ratio", Some("1")),
        ];
        let name = topic(&mut client, v, &settings).await;
        write(&mut client, v, &name, &[("k", Some("1"), none), ("k", Some("2"), none)]).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        // The segment is sealed by the clock.
        write(&mut client, v, &name, &[("k", Some("3"), now())]).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        let all = [
            record(0, "k", Some("1")),
            record(1, "k", Some("2")),
            record(2, "k", Some("3")),
        ];
        assert_eq!(read(&mut client, v, &name, 0, 0).await, all, "{v:?} {none}");
    }
    broker.stop().await;
}

#[tokio::test]
async fn nothing_younger_than_the_minimum_lag_is_compacted() {
    let broker = Broker::start().await;
    let mut client = broker.client().await;
    for v in BOTH {
        let mut settings = EAGER.to_vec();
        settings.push(("min.compaction.lag.ms", Some("5000")));
        let name = topic(&mut client, v, &settings).await;
        write(
            &mut client,
            v,
            &name,
            &[("a", Some("1"), now()), ("a", Some("2"), now())],
        )
        .await;
        roll(&mut client, v, &name, "x").await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let all = [
            record(0, "a", Some("1")),
            record(1, "a", Some("2")),
            record(2, "roll", Some("x")),
        ];
        assert_eq!(read(&mut client, v, &name, 0, 0).await, all, "{v:?}");
        settles(&mut client, v, &name, 0, &all[1..]).await;
    }
    broker.stop().await;
}
