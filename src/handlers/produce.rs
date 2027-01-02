use super::{sb, topic_name};
use crate::batch::{self, BatchHeader};
use crate::broker::Connection;
use crate::log::AppendError;
use crate::records::{self, Keys};
use crate::topics::Partition;
use anyhow::Result;
use kafka_protocol::ResponseError;
use kafka_protocol::messages::produce_response::{
    BatchIndexAndErrorMessage, PartitionProduceResponse, TopicProduceResponse,
};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse};
use std::ops::Range;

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
                Err(ResponseError::InvalidRequiredAcks.into())
            } else if missing_id {
                Err(ResponseError::TransactionalIdAuthorizationFailed.into())
            } else {
                append(conn, &name, p.index, p.records.unwrap_or_default()).await?
            };
            match result {
                Ok(appended) => {
                    r.base_offset = appended.base_offset;
                    r.log_start_offset = appended.log_start_offset;
                }
                Err(refused) => {
                    r.error_code = refused.error.code();
                    r.log_start_offset = refused.log_start_offset;
                    r.error_message = refused.message.map(sb);
                    r.record_errors = refused.records;
                }
            }
            out.partition_responses.push(r);
        }
        response.responses.push(out);
    }
    Ok(response)
}

/// Why a partition's records were not written.
struct Refused {
    error: ResponseError,
    message: Option<String>,
    /// The records at fault, by their place in the batch.
    records: Vec<BatchIndexAndErrorMessage>,
    /// Where the log starts, or -1 where Kafka does not say.
    log_start_offset: i64,
}

impl From<ResponseError> for Refused {
    fn from(error: ResponseError) -> Self {
        Refused {
            error,
            message: None,
            records: Vec::new(),
            log_start_offset: -1,
        }
    }
}

type AppendResult = Result<crate::log::Appended, Refused>;

async fn append(conn: &Connection, topic: &str, partition: i32, records: bytes::Bytes) -> Result<AppendResult> {
    let Some(p) = conn.broker.topics.partition(topic, partition) else {
        return Ok(Err(ResponseError::UnknownTopicOrPartition.into()));
    };
    let batches = match batch::split_and_validate(&records) {
        Ok(b) => b,
        Err(e) => {
            tracing::warn!(topic, partition, "rejecting produce: {e:#}");
            return Ok(Err(ResponseError::CorruptMessage.into()));
        }
    };
    // Markers are the broker's alone to write.
    if batches.iter().any(|(h, _)| h.is_control()) {
        return Ok(Err(Refused {
            message: Some("control batches are written by the broker".into()),
            ..ResponseError::InvalidRecord.into()
        }));
    }
    let name = topic.to_string();
    let result = tokio::task::spawn_blocking(move || {
        // Unpacking takes a while, so it is done before the lock.
        if p.compacted
            && let Some(refused) = check_keys(&p, &name, partition, &records, &batches)
        {
            return Ok(Err(refused));
        }
        let mut log = p.log.lock().unwrap();
        let result = log.append(&records, &batches);
        if result.is_ok() {
            p.high_watermark.send_replace(log.log_end_offset());
        }
        result.map(Ok)
    })
    .await?;
    Ok(match result {
        Ok(a) => a,
        Err(AppendError::OutOfOrderSequence) => Err(ResponseError::OutOfOrderSequenceNumber.into()),
        Err(AppendError::InvalidProducerEpoch) => Err(ResponseError::InvalidProducerEpoch.into()),
        Err(AppendError::MessageTooLarge) => Err(ResponseError::MessageTooLarge.into()),
        Err(AppendError::InvalidTxnState) => Err(ResponseError::InvalidTxnState.into()),
        Err(AppendError::Closed) => Err(ResponseError::KafkaStorageError.into()),
        Err(AppendError::Io(e)) => {
            tracing::error!(topic, partition, "append failed: {e:#}");
            Err(ResponseError::KafkaStorageError.into())
        }
    })
}

/// A compacted topic takes only records that have a key. Returns why the batches are
/// refused, if they are. As in Kafka, this comes before a producer's sequence is looked
/// at, and after the size of the batch.
fn check_keys(
    p: &Partition,
    topic: &str,
    partition: i32,
    records: &[u8],
    batches: &[(BatchHeader, Range<usize>)],
) -> Option<Refused> {
    let (largest, start) = {
        let log = p.log.lock().unwrap();
        (log.config().max_message_bytes, log.log_start_offset())
    };
    if batches.iter().any(|(h, _)| h.size > largest) {
        return Some(ResponseError::MessageTooLarge.into());
    }
    let refused = |error: ResponseError| Refused {
        log_start_offset: start,
        ..error.into()
    };
    for (header, range) in batches {
        let found = records::unpack(&records[range.clone()]).and_then(|r| records::keys(&r, header.record_count));
        let without = match found {
            Ok(Keys::Without(without)) => without,
            Ok(Keys::WrongCount) => return Some(refused(ResponseError::InvalidRecord)),
            Err(e) => {
                tracing::warn!(topic, partition, "rejecting produce: {e:#}");
                return Some(refused(ResponseError::UnknownServerError));
            }
        };
        if without.is_empty() {
            continue;
        }
        let message =
            format!("Compacted topic cannot accept message without key in topic partition {topic}-{partition}");
        // Kafka's summary, which shows the first three.
        let shown: Vec<String> = without
            .iter()
            .take(3)
            .map(|i| format!("RecordError(batchIndex={i}, message='{message}')"))
            .collect();
        let summary = format!(
            "One or more records have been rejected due to {} record errors in total, and only showing the first \
             three errors at most: [{}]",
            without.len(),
            shown.join(", ")
        );
        let at_fault = without.into_iter().map(|i| {
            let mut error = BatchIndexAndErrorMessage::default();
            error.batch_index = i;
            error.batch_index_error_message = Some(sb(message.clone()));
            error
        });
        return Some(Refused {
            message: Some(summary),
            records: at_fault.collect(),
            ..refused(ResponseError::InvalidRecord)
        });
    }
    None
}
