//! Independent Metadata9 literals, pinned generated-codec and automatic epoch clients.
use super::*;
use std::io::{Read, Write};
fn client(file: &str, args: &[String], marker: &str, count: usize) {
    let output = std::process::Command::new("java")
        .arg("--class-path")
        .arg(pinned_java_classpath())
        .arg(std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(file))
        .args(args)
        .output()
        .unwrap();
    eprintln!("{}", String::from_utf8_lossy(&output.stdout));
    assert!(
        output.status.success(),
        "Java {file}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout)
            .matches(marker)
            .count(),
        count
    );
}
fn metadata9_header(correlation: i32) -> Vec<u8> {
    let mut body = discovery_header(3, 9, correlation);
    body.push(0);
    body
}
struct Literal<'a>(&'a [u8], usize);
impl<'a> Literal<'a> {
    fn take(&mut self, count: usize) -> &'a [u8] {
        let start = self.1;
        self.1 += count;
        &self.0[start..self.1]
    }
    fn i32(&mut self) -> i32 {
        i32::from_be_bytes(self.take(4).try_into().unwrap())
    }
    fn i16(&mut self) -> i16 {
        i16::from_be_bytes(self.take(2).try_into().unwrap())
    }
    fn byte(&mut self) -> u8 {
        self.take(1)[0]
    }
    // This deliberately small oracle accepts literal single-byte compact lengths only.
    fn text(&mut self) -> &'a str {
        let count = self.byte();
        assert!(count > 0 && count < 128);
        std::str::from_utf8(self.take(usize::from(count - 1))).unwrap()
    }
}
#[test]
fn kafka_metadata9_two_listener_literals_generated_schema_errors_and_restart() {
    let f = Fixture::new();
    for (format, boot, epoch) in [(true, 10, 0), (false, 12, 1)] {
        let first = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let second = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let ports = [
            first.local_addr().unwrap().port(),
            second.local_addr().unwrap().port(),
        ];
        drop(first);
        drop(second);
        let mut definition = f.definition(format, boot);
        definition.listeners = ports
            .iter()
            .enumerate()
            .map(|(index, &port)| Listener {
                name: format!("metadata-{index}"),
                bind: format!("127.0.0.1:{port}").parse().unwrap(),
                advertised_host: if index == 0 { "127.0.0.1" } else { "localhost" }.into(),
                advertised_port: port,
            })
            .collect();
        let broker = ProduceBroker::serve(workers(), definition);
        assert_eq!(
            broker.0.as_ref().unwrap().serving().owner_partitions,
            [2, 2]
        );
        for (index, port) in ports.into_iter().enumerate() {
            let mut stream = discovery_connect(port);
            let mut request = metadata9_header(710);
            request.extend([0, 1, 1, 1, 0]);
            stream.write_all(&discovery_wire(&request)).unwrap();
            let response = discovery_reply(&mut stream);
            let mut r = Literal(&response, 0);
            assert_eq!(r.i32(), 710);
            assert_eq!(r.byte(), 0);
            assert_eq!(r.i32(), 0);
            assert_eq!(r.byte(), 2);
            assert_eq!(r.i32(), 9);
            assert_eq!(r.text(), if index == 0 { "127.0.0.1" } else { "localhost" });
            assert_eq!(r.i32(), i32::from(port));
            assert_eq!(r.byte(), 0);
            assert_eq!(r.byte(), 0);
            assert_eq!(r.text(), "0000000000000000000000000000000b");
            assert_eq!(r.i32(), 9);
            assert_eq!(r.byte(), 3);
            for name in ["deployment-coordinators", "deployment-events"] {
                assert_eq!(r.i16(), 0);
                assert_eq!(r.text(), name);
                assert_eq!(r.byte(), u8::from(name == "deployment-coordinators"));
                assert_eq!(r.byte(), 3);
                for partition in 0..2 {
                    assert_eq!(r.i16(), 0);
                    assert_eq!(r.i32(), partition);
                    assert_eq!(r.i32(), 9);
                    assert_eq!(r.i32(), epoch);
                    assert_eq!(r.byte(), 2);
                    assert_eq!(r.i32(), 9);
                    assert_eq!(r.byte(), 2);
                    assert_eq!(r.i32(), 9);
                    assert_eq!(r.byte(), 1);
                    assert_eq!(r.byte(), 0);
                }
                assert_eq!(r.i32(), 0x0df8);
                assert_eq!(r.byte(), 0);
            }
            assert_eq!(r.i32(), 0x1fa0);
            assert_eq!(r.byte(), 0);
            assert_eq!(r.1, response.len());
            drop(stream);
            client(
                "tools/metadata/Metadata.java",
                &[
                    format!("127.0.0.1:{port}"),
                    if index == 0 { "127.0.0.1" } else { "localhost" }.into(),
                    epoch.to_string(),
                ],
                "METADATA_SCHEMA_OK",
                6,
            );
            for malformed in [
                vec![0, 128, 128, 128, 128, 16],
                vec![0, 2, 0, 0, 0, 0, 0],
                vec![2, 1, 0, 1, 0, 1, 0, 0, 0, 0],
            ] {
                let mut stream = discovery_connect(port);
                let mut body = discovery_header(3, 9, 711);
                body.extend(malformed);
                stream.write_all(&discovery_wire(&body)).unwrap();
                assert_eq!(stream.read(&mut [0; 1]).unwrap(), 0);
            }
        }
        produce_shutdown(broker);
    }
}
#[test]
fn kafka_metadata9_actual_java_automatic_epoch_two_owner_seek_reconnect_restart() {
    let f = Fixture::new();
    for (format, boot, epoch) in [(true, 10, 0), (false, 12, 1)] {
        let definition = produce_definition(&f, format, boot);
        let port = definition.listeners[0].advertised_port;
        let broker = ProduceBroker::serve(workers(), definition);
        if format {
            let mut stream = discovery_connect(port);
            for partition in [0, 1] {
                for batch in [
                    include_bytes!("../../tests/fixtures/kas-56/java-none.batch").as_slice(),
                    include_bytes!("../../tests/fixtures/kas-56/java-lz4.batch").as_slice(),
                ] {
                    stream
                        .write_all(&produce_wire_request(712, -1, 5000, &[(partition, batch)]))
                        .unwrap();
                    assert_eq!(produce_results(&mut stream, 712)[0].1, 0);
                }
            }
        }
        client(
            "tools/metadata/Epoch.java",
            &[format!("127.0.0.1:{port}"), epoch.to_string()],
            "EPOCH_SESSION_OK",
            4,
        );
        produce_shutdown(broker);
    }
}

#[test]
fn kafka_metadata9_two_listener_refusal_schema_unit() {
    use crate::{
        identity::{AssignmentGeneration, ConfigVersion, LeaderEpoch, PartitionId},
        protocol::{Discovery, Metadata, Topic, codec},
        routing::Binding,
    };
    // Isolated supplied-authority codec oracle, never real owner-availability evidence.
    let f = Fixture::new();
    let broker = f.start(true, 10).unwrap();
    let cluster = ClusterId::new(11).unwrap();
    let topic = TopicId::new(55).unwrap();
    let snapshot = Discovery {
        coordinator_buckets: 1,
        coordinator_mapping_version: 1,
        broker: 9,
        cluster: "0000000000000000000000000000000b".into(),
        fetch: crate::protocol::fetch_session::Cache::new(
            broker.foundation().memory().pool(Pool::Response),
            1,
        )
        .unwrap(),
        _credit: broker
            .foundation()
            .memory()
            .pool(Pool::Catalog)
            .try_reserve(Capacity::new(4096, 1))
            .unwrap(),
        topics: vec![Topic {
            name: "isolated-codec".into(),
            id: topic,
            internal: false,
            route_start: 0,
            routes: (0..2)
                .map(|index| Binding {
                    partition: PartitionId::new(cluster, topic, index).unwrap(),
                    owner: broker.foundation().token(index as usize).unwrap(),
                    assignment: AssignmentGeneration::new(1).unwrap(),
                    config: ConfigVersion::new(1).unwrap(),
                    epoch: LeaderEpoch::new(7).unwrap(),
                })
                .collect(),
        }],
    };
    let mut bytes = metadata9_header(99);
    bytes.extend([0, 0, 1, 1, 0]);
    let request = codec::decode(&bytes, 64).unwrap();
    let mut metadata = Metadata {
        discovery: &snapshot,
        listener: &broker.serving().listeners[0],
        availability: None,
    };
    let capacity = codec::encode(request, Some(&metadata), None).unwrap();
    let bits = [false, true];
    metadata.availability = Some(&bits);
    assert_eq!(
        codec::encode(request, Some(&metadata), None).unwrap(),
        capacity
    );
    let mut wire = vec![0; capacity];
    codec::encode(request, Some(&metadata), Some(&mut wire)).unwrap();
    let at = wire
        .windows(14)
        .position(|bytes| bytes == b"isolated-codec")
        .unwrap()
        + 14
        + 1
        + 1;
    let mut r = Literal(&wire, at);
    assert_eq!(r.i16(), 5);
    assert_eq!(r.i32(), 0);
    assert_eq!(r.i32(), -1);
    assert_eq!(r.i32(), 7);
    assert_eq!(r.byte(), 2);
    assert_eq!(r.i32(), 9);
    assert_eq!(r.byte(), 1);
    assert_eq!(r.byte(), 2);
    assert_eq!(r.i32(), 9);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i16(), 0);
    assert_eq!(r.i32(), 1);
    assert_eq!(r.i32(), 9);
    assert_eq!(r.i32(), 7);
    assert_eq!(r.byte(), 2);
    assert_eq!(r.i32(), 9);
    assert_eq!(r.byte(), 2);
    assert_eq!(r.i32(), 9);
    assert_eq!(r.byte(), 1);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i32(), 0x0df8);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.i32(), 0x1fa0);
    assert_eq!(r.byte(), 0);
    assert_eq!(r.1, capacity);
    assert_eq!(
        codec::encode(request, Some(&metadata), Some(&mut wire[..capacity - 1])).err(),
        Some(codec::Error::Truncated)
    );
    drop(snapshot);
    shutdown(broker);
}
