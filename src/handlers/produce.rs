use super::{sb, topic_name};
use crate::batch;
use crate::broker::Connection;
use crate::log::AppendError;
use anyhow::Result;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse};

pub async fn produce(conn: &Connection, req: ProduceRequest) -> Result<ProduceResponse> {
    let mut response = ProduceResponse::default();
    // Kafka refuses the whole request.
    let missing_id = req.transactional_id.is_none()
        && req.topic_data.iter().flat_map(|t| &t.partition_data).any(|p| {
            let header = p.records.as_deref().map(batch::parse_header);
            header.is_some_and(|h| h.is_ok_and(|h| h.is_transactional()))
        });
    let bad_acks = !matches!(req.acks, -1..=1);
    for topic in req.topic_data {
        let name = topic.name.0.to_string();
        let mut out = TopicProduceResponse::default();
        out.name = topic_name(name.clone());
        for p in topic.partition_data {
            let mut r = PartitionProduceResponse::default();
            r.index = p.index;
            r.base_offset = -1;
            r.log_append_time_ms = -1;
            r.log_start_offset = -1;
            let result = if bad_acks {
                Err((ResponseError::InvalidRequiredAcks, None))
            } else if missing_id {
                Err((ResponseError::TransactionalIdAuthorizationFailed, None))
            } else {
                append(conn, &name, p.index, p.records.unwrap_or_default()).await?
            };
            match result {
                Ok(appended) => {
                    r.base_offset = appended.base_offset;
                    r.log_start_offset = appended.log_start_offset;
                }
                Err((e, message)) => {
                    r.error_code = e.code();
                    r.error_message = message.map(sb);
                }
            }
            out.partition_responses.push(r);
        }
        response.responses.push(out);
    }
    Ok(response)
}

type AppendResult = Result<crate::log::Appended, (ResponseError, Option<&'static str>)>;

async fn append(conn: &Connection, topic: &str, partition: i32, records: bytes::Bytes) -> Result<AppendResult> {
    let Some(p) = conn.broker.topics.partition(topic, partition) else {
        return Ok(Err((ResponseError::UnknownTopicOrPartition, None)));
    };
    let batches = match batch::split_and_validate(&records) {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(topic, partition, "rejecting produce: {e:#}");
            return Ok(Err((ResponseError::CorruptMessage, None)));
        }
    };
    // Markers are the broker's alone to write.
    if batches.iter().any(|(h, _)| h.is_control()) {
        return Ok(Err((
            ResponseError::InvalidRecord,
            Some("control batches are written by the broker"),
        )));
    }
    let result = tokio::task::spawn_blocking(move || {
        let mut log = p.log.lock().unwrap();
        let result = log.append(&records, &batches);
        if result.is_ok() {
            p.high_watermark.send_replace(log.log_end_offset());
        }
        result
    })
    .await?;
    Ok(match result {
        Ok(a) => Ok(a),
        Err(AppendError::OutOfOrderSequence) => Err((ResponseError::OutOfOrderSequenceNumber, None)),
        Err(AppendError::InvalidProducerEpoch) => Err((ResponseError::InvalidProducerEpoch, None)),
        Err(AppendError::MessageTooLarge) => Err((ResponseError::MessageTooLarge, None)),
        Err(AppendError::InvalidTxnState) => Err((ResponseError::InvalidTxnState, None)),
        Err(AppendError::Closed) => Err((ResponseError::KafkaStorageError, None)),
        Err(AppendError::Io(e)) => {
            tracing::error!(topic, partition, "append failed: {e:#}");
            Err((ResponseError::KafkaStorageError, None))
        }
    })
}
