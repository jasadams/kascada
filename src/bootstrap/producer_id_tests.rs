use super::*;
use std::io::Write;
pub(super) fn request(pid: i64, epoch: i16, transaction: Option<&str>, timeout: i32) -> Vec<u8> {
    let mut b = discovery_header(22, 3, 591);
    b.push(0);
    match transaction {
        None => b.push(0),
        Some(t) => {
            b.push((t.len() + 1) as u8);
            b.extend(t.as_bytes());
        }
    }
    b.extend(timeout.to_be_bytes());
    b.extend(pid.to_be_bytes());
    b.extend(epoch.to_be_bytes());
    b.push(0);
    discovery_wire(&b)
}
pub(super) fn allocate(port: u16, request: &[u8]) -> (i16, i64, i16) {
    let mut socket = discovery_connect(port);
    socket.write_all(request).unwrap();
    let b = discovery_reply(&mut socket);
    assert_eq!(b.len(), 22);
    assert_eq!(&b[..9], &[0, 0, 2, 79, 0, 0, 0, 0, 0]);
    assert_eq!(b[21], 0);
    (
        i16::from_be_bytes(b[9..11].try_into().unwrap()),
        i64::from_be_bytes(b[11..19].try_into().unwrap()),
        i16::from_be_bytes(b[19..21].try_into().unwrap()),
    )
}
#[test]
fn producer_id_wire_real_java_fresh_ids_restart_and_issued_produce() {
    let classpath = pinned_java_classpath();
    let f = Fixture::new();
    let mut last = -1;
    let mut committed = Vec::new();
    for (round, (format, boot)) in [(true, 10), (false, 12), (false, 14)]
        .into_iter()
        .enumerate()
    {
        let d = produce_definition(&f, format, boot);
        let port = d.listeners[0].advertised_port;
        let broker = ProduceBroker::serve(workers(), d);
        for (pid, epoch) in [(-1, -1), (last, 0)] {
            let out = std::process::Command::new("java")
                .arg("--class-path")
                .arg(&classpath)
                .arg(
                    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("tools/producer-id/ProducerId.java"),
                )
                .arg(format!("127.0.0.1:{port}"))
                .arg(pid.to_string())
                .arg(if pid == -1 {
                    "-1".into()
                } else {
                    epoch.to_string()
                })
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            let allocated = String::from_utf8(out.stdout)
                .unwrap()
                .trim()
                .strip_prefix("PID_OK ")
                .unwrap()
                .parse::<i64>()
                .unwrap();
            assert!(allocated > last);
            last = allocated;
        }
        for (transaction, timeout, pid, epoch, code) in [
            (Some("transaction"), 60000, -1, -1, 42),
            (None, 0, -1, -1, 50),
            (None, 60000, -2, 0, 42),
        ] {
            assert_eq!(
                allocate(port, &request(pid, epoch, transaction, timeout)),
                (code, -1, -1)
            );
        }
        let allocated = allocate(port, &request(last, 0, None, 60000));
        assert_eq!(allocated, (0, last + 1, 0));
        last = allocated.1;
        for (pid, code) in [(last, 0), (last + 1, 59)] {
            let mut batch =
                include_bytes!("../../tools/codec-fixtures/vectors/java-lz4.batch").to_vec();
            batch[43..51].copy_from_slice(&pid.to_be_bytes());
            batch[51..53].copy_from_slice(&0i16.to_be_bytes());
            batch[53..57].copy_from_slice(&0i32.to_be_bytes());
            let crc = crc32c::crc32c(&batch[21..]);
            batch[17..21].copy_from_slice(&crc.to_be_bytes());
            let mut stream = discovery_connect(port);
            stream
                .write_all(&produce_wire_request(
                    592,
                    1,
                    5000,
                    &[(0, &batch), (1, &batch)],
                ))
                .unwrap();
            let results = produce_results(&mut stream, 592);
            assert_eq!(results.len(), 2);
            assert!(
                results
                    .iter()
                    .all(|r| r.1 == code && r.2 == if code == 0 { round as i64 * 3 } else { -1 }),
                "{results:?}"
            );
            if code == 0 {
                committed.push(batch);
            }
        }
        for partition in 0..2 {
            super::producer_retry_tests::records(port, partition, &committed);
        }
        produce_shutdown(broker);
    }
}

#[test]
fn producer_id_namespace_failure_fences_allocation_and_restart_preserves_high_water() {
    let f = Fixture::new();
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    assert_eq!(allocate(port, &request(-1, -1, None, 60000)), (0, 0, 0));
    let database = f.0.join("catalog.sqlite");
    let moved = f.0.join("catalog-moved.sqlite");
    std::fs::rename(&database, &moved).unwrap();
    let result = allocate(port, &request(-1, -1, None, 60000));
    std::fs::rename(&moved, &database).unwrap();
    assert_eq!(result, (56, -1, -1));
    assert_eq!(allocate(port, &request(-1, -1, None, 60000)), (56, -1, -1));
    produce_shutdown(broker);
    let d = produce_definition(&f, false, 12);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(workers(), d);
    assert_eq!(allocate(port, &request(-1, -1, None, 60000)), (0, 1, 0));
    produce_shutdown(broker);
}

#[test]
fn producer_id_operation_budget_exhaustion_refuses_without_reuse() {
    let f = Fixture::new();
    let options = || {
        let mut raw = BrokerConfig {
            shards: 2,
            ..BrokerConfig::default()
        };
        raw.limits.operations = 128;
        let config = raw.validate().unwrap();
        WorkerOptions {
            driver: DriverMode::Polling,
            startup_policy: StartupPolicy::Fail,
            affinity: None,
            cpu_policy: CpuPolicy::AllowSharing,
        }
        .validate(&config, CpuEnvironment::discover().unwrap())
        .unwrap()
    };
    let d = produce_definition(&f, true, 10);
    let port = d.listeners[0].advertised_port;
    let broker = ProduceBroker::serve(options(), d);
    let mut last = -1;
    let mut exhausted = false;
    for _ in 0..129 {
        let (code, pid, epoch) = allocate(port, &request(-1, -1, None, 60000));
        if code == 0 {
            assert!(!exhausted);
            assert_eq!((pid, epoch), (last + 1, 0));
            last = pid;
        } else {
            assert_eq!((code, pid, epoch), (56, -1, -1));
            exhausted = true;
        }
    }
    assert!(exhausted && last >= 0);
    produce_shutdown(broker);
    let conn = rusqlite::Connection::open(f.0.join("catalog.sqlite")).unwrap();
    let high: i64 = conn
        .query_row("SELECT producer_high FROM authority", [], |r| r.get(0))
        .unwrap();
    let operations: i64 = conn
        .query_row("SELECT count(*) FROM operations", [], |r| r.get(0))
        .unwrap();
    assert_eq!(high, last);
    assert_eq!(operations, 128);
    drop(conn);
    // A full operation ledger also refuses a new boot rather than rewriting history.
    assert!(Broker::serve(options(), produce_definition(&f, false, 12), WAIT).is_err());
}
