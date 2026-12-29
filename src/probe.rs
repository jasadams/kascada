//! `kascada probe`: the health check. It asks a running broker whether it answers and
//! whether everything it stores can still be written.

use crate::handlers::WRITE_ERRORS_TAG;
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::{ApiVersionsRequest, DescribeLogDirsRequest, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Fails if the broker does not answer, or has stopped accepting writes.
pub async fn probe(address: &str) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), check(address))
        .await
        .context("timed out")?
}

async fn check(address: &str) -> Result<()> {
    let mut stream = TcpStream::connect(address).await?;
    let versions = call(&mut stream, 0, ApiVersionsRequest::default()).await?;
    if versions.error_code != 0 {
        bail!("ApiVersions failed with error code {}", versions.error_code);
    }
    // No topics: only the state of the data directory is wanted, not partition sizes.
    let mut request = DescribeLogDirsRequest::default();
    request.topics = Some(Vec::new());
    let response = call(&mut stream, 4, request).await?;
    if response.error_code != 0 {
        bail!("DescribeLogDirs failed with error code {}", response.error_code);
    }
    let [dir] = &response.results[..] else {
        bail!("expected one data directory, got {}", response.results.len());
    };
    if dir.error_code != 0 {
        let errors = dir.unknown_tagged_fields.get(&WRITE_ERRORS_TAG);
        bail!(
            "the broker has stopped accepting some writes; fix the cause and restart it\n{}",
            String::from_utf8_lossy(errors.map_or(&[], |e| e))
        );
    }
    println!("ok");
    Ok(())
}

async fn call<R: Request>(stream: &mut TcpStream, version: i16, request: R) -> Result<R::Response> {
    let mut header = RequestHeader::default();
    header.request_api_key = R::KEY;
    header.request_api_version = version;
    header.client_id = Some(StrBytes::from_static_str("probe"));
    let mut frame = BytesMut::new();
    header.encode(&mut frame, R::header_version(version))?;
    request.encode(&mut frame, version)?;
    stream.write_i32(frame.len() as i32).await?;
    stream.write_all(&frame).await?;
    let len = stream.read_i32().await?;
    let mut body = vec![0u8; usize::try_from(len).context("bad response size")?];
    stream.read_exact(&mut body).await?;
    let mut body = Bytes::from(body);
    ResponseHeader::decode(&mut body, R::Response::header_version(version))?;
    R::Response::decode(&mut body, version)
}
