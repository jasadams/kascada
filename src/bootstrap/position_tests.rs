use super::*;
use std::io::Write;
pub(in crate::bootstrap) static JAVA_EPOCH_REQUESTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
fn position_request(
    key: i16,
    correlation: i32,
    isolation: u8,
    topic: &str,
    partition: i32,
    current: i32,
    value: i64,
) -> Vec<u8> {
    let mut body = discovery_header(key, if key == 2 { 4 } else { 3 }, correlation);
    body.extend((-1i32).to_be_bytes());
    if key == 2 {
        body.push(isolation);
    }
    body.extend(1i32.to_be_bytes());
    body.extend((topic.len() as i16).to_be_bytes());
    body.extend(topic.as_bytes());
    body.extend(1i32.to_be_bytes());
    body.extend(partition.to_be_bytes());
    body.extend(current.to_be_bytes());
    if key == 2 {
        body.extend(value.to_be_bytes());
    } else {
        body.extend((value as i32).to_be_bytes());
    }
    discovery_wire(&body)
}
fn query(
    stream: &mut std::net::TcpStream,
    key: i16,
    isolation: u8,
    current: i32,
    value: i64,
) -> (i16, i64, i64, i32) {
    stream
        .write_all(&position_request(
            key,
            201,
            isolation,
            "deployment-events",
            0,
            current,
            value,
        ))
        .unwrap();
    let b = discovery_reply(stream);
    assert_eq!(&b[..12], &[0, 0, 0, 201, 0, 0, 0, 0, 0, 0, 0, 1]);
    let n = i16::from_be_bytes(b[12..14].try_into().unwrap()) as usize;
    assert_eq!(&b[14..14 + n], b"deployment-events");
    let at = 14 + n;
    assert_eq!(&b[at..at + 4], &1i32.to_be_bytes());
    let at = at + 4;
    if key == 2 {
        assert_eq!(&b[at..at + 4], &0i32.to_be_bytes());
        assert_eq!(b.len(), at + 26);
        (
            i16::from_be_bytes(b[at + 4..at + 6].try_into().unwrap()),
            i64::from_be_bytes(b[at + 6..at + 14].try_into().unwrap()),
            i64::from_be_bytes(b[at + 14..at + 22].try_into().unwrap()),
            i32::from_be_bytes(b[at + 22..].try_into().unwrap()),
        )
    } else {
        assert_eq!(&b[at + 2..at + 6], &0i32.to_be_bytes());
        assert_eq!(b.len(), at + 18);
        (
            i16::from_be_bytes(b[at..at + 2].try_into().unwrap()),
            -1,
            i64::from_be_bytes(b[at + 10..].try_into().unwrap()),
            i32::from_be_bytes(b[at + 6..at + 10].try_into().unwrap()),
        )
    }
}
#[test]
fn kafka_positions_wire_timestamp_epoch_restart_and_real_java_seek() {
    let classpath = pinned_java_classpath();
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut stream = discovery_connect(port);
    assert_eq!(query(&mut stream, 2, 0, -1, -2), (0, -1, 0, 0));
    assert_eq!(query(&mut stream, 2, 0, -1, -1), (0, -1, 0, 0));
    for batch in [
        include_bytes!("../../tests/fixtures/kas-56/java-none.batch").as_slice(),
        include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch").as_slice(),
    ] {
        stream
            .write_all(&produce_wire_request(200, 1, 5000, &[(0, batch)]))
            .unwrap();
        let r = produce_results(&mut stream, 200);
        assert_eq!(r[0].1, 0);
    }
    for isolation in [0, 1] {
        for (target, timestamp, offset) in [
            (994, 1000, 0),
            (995, 1000, 0),
            (1000, 1000, 0),
            (1001, 1010, 2),
            (1010, 1010, 2),
            (1011, -1, -1),
        ] {
            assert_eq!(
                query(&mut stream, 2, isolation, -1, target),
                (0, timestamp, offset, if offset < 0 { -1 } else { 0 })
            );
        }
        assert_eq!(query(&mut stream, 2, isolation, -1, -1), (0, -1, 6, 0));
    }
    assert_eq!(query(&mut stream, 2, 2, -1, -1), (42, -1, -1, -1));
    assert_eq!(query(&mut stream, 2, 0, 1, -1), (75, -1, -1, -1));
    for requested in [-1, 1, 99] {
        assert_eq!(query(&mut stream, 23, 0, -1, requested), (0, -1, -1, -1));
    }
    assert_eq!(query(&mut stream, 23, 0, -1, 0), (0, -1, 6, 0));
    let java = |port| {
        let out = std::process::Command::new("java")
            .arg("--class-path")
            .arg(&classpath)
            .arg(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tools/seek/Seek.java"))
            .arg(format!("127.0.0.1:{port}"))
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "Java seek: {}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout)
                .matches("SEEK_OK")
                .count(),
            4
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout)
                .matches("EPOCH_WIRE_OK")
                .count(),
            4
        );
    };
    let before = JAVA_EPOCH_REQUESTS.load(std::sync::atomic::Ordering::SeqCst);
    java(port);
    assert_eq!(
        JAVA_EPOCH_REQUESTS.load(std::sync::atomic::Ordering::SeqCst),
        before,
        "Update acceptance: public position API now performs epoch validation"
    );
    drop(stream);
    produce_shutdown(broker);
    let d = produce_definition(&f, false, 12);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut stream = discovery_connect(port);
    assert_eq!(query(&mut stream, 2, 1, -1, -1), (0, -1, 6, 1));
    assert_eq!(query(&mut stream, 23, 0, -1, 0), (0, -1, 6, 0));
    assert_eq!(query(&mut stream, 23, 0, -1, 1), (0, -1, 6, 1));
    assert_eq!(query(&mut stream, 23, 0, 0, 0), (74, -1, -1, -1));
    let before = JAVA_EPOCH_REQUESTS.load(std::sync::atomic::Ordering::SeqCst);
    java(port);
    assert_eq!(
        JAVA_EPOCH_REQUESTS.load(std::sync::atomic::Ordering::SeqCst),
        before,
        "Update acceptance: public position API now performs epoch validation"
    );
    drop(stream);
    produce_shutdown(broker);
}

#[test]
fn kafka_positions_same_start_epochs_and_missing_routes() {
    let f = Fixture::new();
    for (format, boot, epoch) in [(true, 10, 0), (false, 12, 1), (false, 14, 2)] {
        let d = produce_definition(&f, format, boot);
        let port = d.listeners[0].advertised_port;
        let broker = ProduceBroker::serve(workers(), d);
        let mut s = discovery_connect(port);
        for requested in 0..=epoch {
            assert_eq!(
                query(&mut s, 23, 0, -1, i64::from(requested)),
                (0, -1, 0, requested)
            );
        }
        assert_eq!(
            query(&mut s, 23, 0, -1, i64::from(epoch + 1)),
            (0, -1, -1, -1)
        );
        for (topic, partition) in [
            ("absent", 0),
            ("deployment-events", 99),
            ("__kascada_coordinator", 0),
        ] {
            s.write_all(&position_request(2, 202, 0, topic, partition, -1, -1))
                .unwrap();
            let b = discovery_reply(&mut s);
            let n = i16::from_be_bytes(b[12..14].try_into().unwrap()) as usize;
            let at = 14 + n + 4;
            assert_eq!(&b[at + 4..at + 6], &3i16.to_be_bytes());
            assert_eq!(&b[at + 14..at + 22], &(-1i64).to_be_bytes());
        }
        drop(s);
        produce_shutdown(broker);
    }
}

#[test]
fn kafka_positions_withheld_sync_excludes_speculative_timestamp_and_latest() {
    let _serial = PRODUCE_SYNC_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let f = Fixture::new();
    let control = ProduceSyncControl::install(&f);
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut producer = discovery_connect(port);
    producer
        .write_all(&produce_wire_request(
            205,
            1,
            5000,
            &[(
                0,
                include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch"),
            )],
        ))
        .unwrap();
    produce_wait_gate(&control);
    let mut reader = discovery_connect(port);
    assert_eq!(query(&mut reader, 2, 1, -1, -1), (0, -1, 0, 0));
    assert_eq!(query(&mut reader, 2, 1, -1, 1000), (0, -1, -1, -1));
    assert_eq!(query(&mut reader, 23, 0, -1, 0), (0, -1, 0, 0));
    drop(reader);
    control.release();
    assert_eq!(produce_results(&mut producer, 205), vec![(0, 0, 0)]);
    let mut reader = discovery_connect(port);
    assert_eq!(query(&mut reader, 2, 1, -1, 1001), (0, 1010, 2, 0));
    drop((reader, producer));
    control.retire();
    produce_shutdown(broker);
}

#[test]
fn kafka_positions_semantic_errors_empty_groups_duplicates_and_connection_reuse() {
    // Kafka3.4 KafkaApis maps every topic block and flags all duplicate
    // TopicPartitions individually. These expected rows are independent wire oracles.
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    let mut stream = discovery_connect(port);
    let send = |stream: &mut std::net::TcpStream, key: i16, groups: &[(&str, &[(i32, i64)])]| {
        let mut b = discovery_header(key, if key == 2 { 4 } else { 3 }, 206);
        b.extend((-1i32).to_be_bytes());
        if key == 2 {
            b.push(0);
        }
        b.extend((groups.len() as i32).to_be_bytes());
        for (name, rows) in groups {
            b.extend((name.len() as i16).to_be_bytes());
            b.extend(name.as_bytes());
            b.extend((rows.len() as i32).to_be_bytes());
            for (index, value) in *rows {
                b.extend(index.to_be_bytes());
                b.extend((-1i32).to_be_bytes());
                if key == 2 {
                    b.extend(value.to_be_bytes());
                } else {
                    b.extend((*value as i32).to_be_bytes());
                }
            }
        }
        stream.write_all(&discovery_wire(&b)).unwrap();
        discovery_reply(stream)
    };
    let expected = |key: i16, groups: &[(&str, &[(i32, i16)])]| {
        let mut b = 206i32.to_be_bytes().to_vec();
        b.extend(0i32.to_be_bytes());
        b.extend((groups.len() as i32).to_be_bytes());
        for (name, rows) in groups {
            b.extend((name.len() as i16).to_be_bytes());
            b.extend(name.as_bytes());
            b.extend((rows.len() as i32).to_be_bytes());
            for (index, code) in *rows {
                if key == 23 {
                    b.extend(code.to_be_bytes());
                }
                b.extend(index.to_be_bytes());
                if key == 2 {
                    b.extend(code.to_be_bytes());
                    b.extend((-1i64).to_be_bytes());
                    b.extend((if *code == 0 { 0i64 } else { -1 }).to_be_bytes());
                    b.extend((if *code == 0 { 0i32 } else { -1 }).to_be_bytes());
                } else {
                    b.extend((if *code == 0 { 0i32 } else { -1 }).to_be_bytes());
                    b.extend((if *code == 0 { 0i64 } else { -1 }).to_be_bytes());
                }
            }
        }
        b
    };
    assert_eq!(
        send(
            &mut stream,
            2,
            &[("deployment-events", &[(0, -3), (1, -1)])]
        ),
        expected(2, &[("deployment-events", &[(0, 42), (1, 0)])])
    );
    assert_eq!(query(&mut stream, 2, 0, -1, -1), (0, -1, 0, 0));
    for key in [2, 23] {
        assert_eq!(
            send(
                &mut stream,
                key,
                &[("absent", &[]), ("deployment-events", &[])]
            ),
            expected(key, &[("absent", &[]), ("deployment-events", &[])])
        );
        assert_eq!(send(&mut stream, key, &[]), expected(key, &[]));
    }
    assert_eq!(
        send(
            &mut stream,
            2,
            &[("deployment-events", &[(0, -1), (0, -2), (1, -1)])]
        ),
        expected(2, &[("deployment-events", &[(0, 42), (0, 42), (1, 0)])])
    );
    assert_eq!(
        send(
            &mut stream,
            2,
            &[
                ("deployment-events", &[(0, -1)]),
                ("deployment-events", &[(0, -2), (1, -1)])
            ]
        ),
        expected(
            2,
            &[
                ("deployment-events", &[(0, 42)]),
                ("deployment-events", &[(0, 42), (1, 0)])
            ]
        )
    );
    assert_eq!(
        send(
            &mut stream,
            2,
            &[
                ("deployment-events", &[(0, -1)]),
                ("deployment-events", &[(1, -1)])
            ]
        ),
        expected(
            2,
            &[
                ("deployment-events", &[(0, 0)]),
                ("deployment-events", &[(1, 0)])
            ]
        )
    );
    // OFL's primary ReplicaManager implementation independently maps every
    // requested entry; it does not apply ListOffsets duplicate detection.
    assert_eq!(
        send(
            &mut stream,
            23,
            &[("deployment-events", &[(0, 0), (0, 0), (1, 0)])]
        ),
        expected(23, &[("deployment-events", &[(0, 0), (0, 0), (1, 0)])]),
    );
    assert_eq!(query(&mut stream, 2, 0, -1, -1), (0, -1, 0, 0));
    drop(stream);
    produce_shutdown(broker);
}
