//! Independent framing and cooperative-progress checks for coordinator schemas.
use super::codec::Error;
use super::coordinator::Request;
use std::{
    future::Future,
    pin::pin,
    task::{Context, Poll, Waker},
};
fn drive<F: Future>(future: F) -> (F::Output, usize) {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut future = pin!(future);
    let mut polls = 0;
    loop {
        polls += 1;
        assert!(polls < 1_000_000, "finite codec progress");
        if let Poll::Ready(result) = future.as_mut().poll(&mut cx) {
            return (result, polls);
        }
    }
}
fn vi(out: &mut Vec<u8>, mut value: usize) {
    loop {
        let b = (value & 127) as u8;
        value >>= 7;
        out.push(b | if value == 0 { 0 } else { 128 });
        if value == 0 {
            break;
        }
    }
}
fn text(out: &mut Vec<u8>, text: &str) {
    vi(out, text.len() + 1);
    out.extend(text.as_bytes());
}
fn header(key: i16, version: i16) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend(key.to_be_bytes());
    b.extend(version.to_be_bytes());
    b.extend(71i32.to_be_bytes());
    b.extend((-1i16).to_be_bytes());
    b
}
#[test]
fn coordinator_schema_versions_dense_unknown_tags_and_duplicate_tag_refusal() {
    let mut bytes = header(10, 3);
    vi(&mut bytes, 65);
    for tag in 0..65 {
        vi(&mut bytes, tag);
        bytes.push(0);
    }
    text(&mut bytes, "é");
    bytes.extend([0, 0]);
    let (result, polls) = drive(Request::decode(&bytes, 128, 65536));
    assert!(polls >= 66, "65 tags must not run in one turn");
    let request = result.unwrap();
    assert_eq!(request.group, "é");
    assert_eq!(request.key, 10);
    let mut bad = header(10, 3);
    bad.extend([2, 0, 0, 0, 0]);
    text(&mut bad, "a");
    bad.extend([0, 0]);
    assert!(matches!(
        drive(Request::decode(&bad, 128, 65536)).0,
        Err(Error::Invalid)
    ));
    for (key, version) in [(10, 1), (10, 4), (8, 7), (8, 9), (9, 6), (9, 8)] {
        assert!(matches!(
            drive(Request::decode(&header(key, version), 128, 65536)).0,
            Err(Error::Unsupported)
        ));
    }
    for length in 0..bytes.len() {
        assert!(
            drive(Request::decode(&bytes[..length], 128, 65536))
                .0
                .is_err(),
            "truncated prefix {length}"
        );
    }
}
#[test]
fn coordinator_empty_topic_decode_and_selection_cursor_both_yield() {
    let mut bytes = header(9, 7);
    bytes.push(0);
    text(&mut bytes, "");
    vi(&mut bytes, 129);
    for _ in 0..128 {
        text(&mut bytes, "topic");
        bytes.extend([1, 0]);
    }
    bytes.extend([0, 0]);
    let (request, polls) = drive(Request::decode(&bytes, 128, 65536));
    assert!(polls >= 129);
    let request = request.unwrap();
    assert_eq!(request.entries, 0);
    let mut cursor = request.partitions();
    let (item, polls) = drive(cursor.next());
    assert!(item.is_none());
    assert!(polls >= 129, "empty selections must cooperate too");
    let (length, polls) = drive(request.offset_response(&[], 0, None));
    assert!(length.unwrap() > 8);
    assert!(polls >= 129);
}
#[test]
fn coordinator_large_metadata_utf8_validation_is_bounded_and_invalid_bytes_refuse() {
    let mut bytes = header(8, 8);
    bytes.push(0);
    text(&mut bytes, "a");
    bytes.extend((-1i32).to_be_bytes());
    text(&mut bytes, "");
    bytes.extend([0, 2]);
    text(&mut bytes, "topic");
    bytes.push(2);
    bytes.extend(0i32.to_be_bytes());
    bytes.extend(9i64.to_be_bytes());
    bytes.extend((-1i32).to_be_bytes());
    let start = bytes.len();
    text(&mut bytes, &"é".repeat(40000));
    bytes.extend([0, 0, 0]);
    let (request, polls) = drive(Request::decode(&bytes, 128, 65536));
    assert!(polls >= 3);
    let request = request.unwrap();
    let mut cursor = request.partitions();
    let (part, _) = drive(cursor.next());
    assert_eq!(part.unwrap().metadata.unwrap().len(), 80000);
    let mut bad = bytes.clone();
    bad[start + 6] = 0xff;
    assert!(matches!(
        drive(Request::decode(&bad, 128, 65536)).0,
        Err(Error::Invalid)
    ));
}
