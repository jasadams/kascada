//! Request dispatch: decode a request, run its handler, encode the response.

mod admin;
mod fetch;
mod groups;
mod inspect;
mod produce;
mod request_log;
mod transactions;

pub use admin::WRITE_ERRORS_TAG;
pub(crate) use request_log::TARGET as REQUEST_LOG;

use crate::broker::Connection;
use anyhow::{Result, bail};
use bytes::{Bytes, BytesMut};
use kafka_protocol::ResponseError;
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsResponse, RequestHeader, RequestKind, ResponseHeader, ResponseKind, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};

/// Every API this broker implements and the versions it supports.
pub const SUPPORTED_APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::Produce, 3, 9),
    (ApiKey::Fetch, 4, 12),
    (ApiKey::ListOffsets, 1, 6),
    (ApiKey::Metadata, 0, 12),
    (ApiKey::OffsetCommit, 2, 6),
    (ApiKey::OffsetFetch, 1, 7),
    (ApiKey::FindCoordinator, 0, 4),
    // Versions that would carry static membership (group.instance.id) are not offered.
    (ApiKey::JoinGroup, 0, 4),
    (ApiKey::Heartbeat, 0, 2),
    (ApiKey::LeaveGroup, 0, 2),
    (ApiKey::SyncGroup, 0, 2),
    (ApiKey::DescribeGroups, 0, 5),
    (ApiKey::ListGroups, 0, 4),
    (ApiKey::ApiVersions, 0, 3),
    (ApiKey::CreateTopics, 2, 7),
    (ApiKey::DeleteTopics, 1, 5),
    (ApiKey::InitProducerId, 0, 4),
    // Only Kafka's first transaction protocol: higher versions belong to the second.
    (ApiKey::AddPartitionsToTxn, 0, 3),
    (ApiKey::EndTxn, 0, 3),
    // Consumer offsets inside a transaction.
    (ApiKey::AddOffsetsToTxn, 0, 3),
    (ApiKey::TxnOffsetCommit, 0, 3),
    (ApiKey::DescribeLogDirs, 1, 4),
    // Looking inside transactions.
    (ApiKey::ListTransactions, 0, 2),
    (ApiKey::DescribeTransactions, 0, 0),
    (ApiKey::DescribeProducers, 0, 0),
];

fn supported(key: ApiKey, version: i16) -> bool {
    SUPPORTED_APIS
        .iter()
        .any(|(k, min, max)| *k == key && (*min..=*max).contains(&version))
}

pub fn sb(s: impl Into<String>) -> StrBytes {
    StrBytes::from_string(s.into())
}

pub fn topic_name(s: impl Into<String>) -> TopicName {
    TopicName(sb(s))
}

pub fn code(e: Option<ResponseError>) -> i16 {
    e.map_or(0, |e| e.code())
}

/// Handle one request frame. Returns the response frame body, or `None` when no
/// response is sent (produce with acks=0).
pub async fn handle(conn: &Connection, mut frame: Bytes) -> Result<Option<BytesMut>> {
    let Some((key, version, correlation_id)) = crate::broker::peek_api(&frame) else {
        bail!("request too short");
    };
    let Ok(api) = ApiKey::try_from(key) else {
        bail!("unknown API key {key}");
    };
    if api == ApiKey::ApiVersions && !supported(api, version) {
        // Clients send their newest ApiVersions; answer in v0 so they can downgrade.
        let response = api_versions(Some(ResponseError::UnsupportedVersion));
        return encode(
            ApiKey::ApiVersions,
            0,
            correlation_id,
            &ResponseKind::ApiVersions(response),
        )
        .map(Some);
    }
    if !supported(api, version) {
        bail!("unsupported {api:?} version {version}");
    }
    let header = RequestHeader::decode(&mut frame, api.request_header_version(version))?;
    let request = RequestKind::decode(api, &mut frame, version)?;
    let client_id = header.client_id.as_ref().map(|c| c.to_string()).unwrap_or_default();
    // Nothing is put together unless it will be logged.
    let logged = tracing::enabled!(target: request_log::TARGET, tracing::Level::DEBUG)
        .then(|| request_log::asked(&request))
        .flatten()
        .map(|asked| format!("[{client_id}] {asked}"));
    let response = match request {
        RequestKind::ApiVersions(_) => ResponseKind::ApiVersions(api_versions(None)),
        RequestKind::Metadata(r) => ResponseKind::Metadata(admin::metadata(conn, r, version).await?),
        RequestKind::CreateTopics(r) => ResponseKind::CreateTopics(admin::create_topics(conn, r).await?),
        RequestKind::DeleteTopics(r) => ResponseKind::DeleteTopics(admin::delete_topics(conn, r).await?),
        RequestKind::FindCoordinator(r) => ResponseKind::FindCoordinator(admin::find_coordinator(conn, r, version)),
        RequestKind::InitProducerId(r) => {
            ResponseKind::InitProducerId(transactions::init_producer_id(conn, r, version).await?)
        }
        RequestKind::AddPartitionsToTxn(r) => {
            ResponseKind::AddPartitionsToTxn(transactions::add_partitions(conn, r, version).await?)
        }
        RequestKind::EndTxn(r) => ResponseKind::EndTxn(transactions::end_txn(conn, r, version).await?),
        RequestKind::ListTransactions(r) => ResponseKind::ListTransactions(inspect::list_transactions(conn, r).await?),
        RequestKind::DescribeTransactions(r) => {
            ResponseKind::DescribeTransactions(inspect::describe_transactions(conn, r).await?)
        }
        RequestKind::DescribeProducers(r) => {
            ResponseKind::DescribeProducers(inspect::describe_producers(conn, r).await?)
        }
        RequestKind::AddOffsetsToTxn(r) => {
            ResponseKind::AddOffsetsToTxn(transactions::add_offsets(conn, r, version).await?)
        }
        RequestKind::TxnOffsetCommit(r) => {
            ResponseKind::TxnOffsetCommit(transactions::txn_offset_commit(conn, r).await?)
        }
        RequestKind::DescribeLogDirs(r) => ResponseKind::DescribeLogDirs(admin::describe_log_dirs(conn, r).await?),
        RequestKind::Produce(r) => {
            let acks = r.acks;
            let response = produce::produce(conn, r).await?;
            if acks == 0 {
                // The producer is told of a failure only by the connection closing.
                let mut partitions = response.responses.iter().flat_map(|t| &t.partition_responses);
                if partitions.any(|p| p.error_code != 0) {
                    bail!("a produce with acks=0 failed");
                }
                return Ok(None);
            }
            ResponseKind::Produce(response)
        }
        RequestKind::Fetch(r) => ResponseKind::Fetch(fetch::fetch(conn, r, version).await?),
        RequestKind::ListOffsets(r) => ResponseKind::ListOffsets(fetch::list_offsets(conn, r, version).await?),
        RequestKind::JoinGroup(r) => ResponseKind::JoinGroup(groups::join(conn, r, version, client_id).await),
        RequestKind::SyncGroup(r) => ResponseKind::SyncGroup(groups::sync(conn, r).await),
        RequestKind::Heartbeat(r) => ResponseKind::Heartbeat(groups::heartbeat(conn, r)),
        RequestKind::LeaveGroup(r) => ResponseKind::LeaveGroup(groups::leave(conn, r, version)),
        RequestKind::DescribeGroups(r) => ResponseKind::DescribeGroups(groups::describe(conn, r)),
        RequestKind::ListGroups(r) => ResponseKind::ListGroups(groups::list(conn, r)),
        RequestKind::OffsetCommit(r) => ResponseKind::OffsetCommit(groups::offset_commit(conn, r).await?),
        RequestKind::OffsetFetch(r) => ResponseKind::OffsetFetch(groups::offset_fetch(conn, r, version).await?),
        other => bail!("no handler for {other:?}"),
    };
    if let Some(asked) = logged
        && let Some(answered) = request_log::answered(&response)
    {
        tracing::debug!(target: request_log::TARGET, "{asked} -> {answered}");
    }
    encode(api, version, correlation_id, &response).map(Some)
}

fn encode(api: ApiKey, version: i16, correlation_id: i32, response: &ResponseKind) -> Result<BytesMut> {
    let mut out = BytesMut::new();
    let mut header = ResponseHeader::default();
    header.correlation_id = correlation_id;
    header.encode(&mut out, api.response_header_version(version))?;
    response.encode(&mut out, version)?;
    Ok(out)
}

fn api_versions(error: Option<ResponseError>) -> ApiVersionsResponse {
    let mut r = ApiVersionsResponse::default();
    r.error_code = code(error);
    r.api_keys = SUPPORTED_APIS
        .iter()
        .map(|(k, min, max)| {
            let mut v = ApiVersion::default();
            v.api_key = *k as i16;
            v.min_version = *min;
            v.max_version = *max;
            v
        })
        .collect();
    r
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advertised_versions_are_ones_the_protocol_library_can_encode() {
        for (key, min, max) in SUPPORTED_APIS {
            let range = key.valid_versions();
            assert!(
                range.min <= *min && *max <= range.max,
                "{key:?} {min}..={max} outside {range:?}"
            );
        }
    }
}
