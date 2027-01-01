use std::fmt::Display;
use std::io::{self, Read, Write};
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    FetchRequest, FetchResponse, InitProducerIdRequest, InitProducerIdResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, ProduceRequest, ProduceResponse,
    RequestHeader, ResponseHeader, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};

use crate::{Broker, Topic};

mod classic;
mod groups;
mod modern;
pub(crate) mod sasl;

const MAX_REQUEST_BYTES: usize = 100 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 128 * 1024 * 1024;
const MAX_FETCH_WAIT: Duration = Duration::from_secs(30);

// Produce and Fetch start with record batches. Fetch keeps topic names and uses full requests.
const SUPPORTED_APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::Produce, 3, 9),
    (ApiKey::Fetch, 4, 10),
    (ApiKey::ListOffsets, 1, 6),
    (ApiKey::Metadata, 0, 12),
    (ApiKey::ApiVersions, 0, 4),
    (ApiKey::CreateTopics, 2, 7),
];

const DISKLESS_APIS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::FindCoordinator, 0, 4),
    (ApiKey::JoinGroup, 0, 9),
    (ApiKey::SyncGroup, 0, 5),
    (ApiKey::Heartbeat, 0, 4),
    (ApiKey::LeaveGroup, 0, 5),
    (ApiKey::OffsetCommit, 2, 9),
    (ApiKey::OffsetFetch, 2, 9),
    (ApiKey::InitProducerId, 0, 2),
    (ApiKey::ConsumerGroupHeartbeat, 0, 1),
];

pub fn serve(mut stream: impl Read + Write, broker: &Broker, secure: bool) -> io::Result<()> {
    while let Some(frame) = read_frame(&mut stream, MAX_REQUEST_BYTES)? {
        if let Some(response) = handle_frame(frame, broker, secure)? {
            write_frame(&mut stream, &response)?;
        }
    }
    Ok(())
}

fn write_frame(writer: &mut impl Write, frame: &[u8]) -> io::Result<()> {
    writer.write_all(&(frame.len() as i32).to_be_bytes())?;
    writer.write_all(frame)?;
    writer.flush()
}

fn read_frame(reader: &mut impl Read, limit: usize) -> io::Result<Option<Bytes>> {
    let mut size = [0; 4];
    loop {
        match reader.read(&mut size[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    reader.read_exact(&mut size[1..])?;
    let size = i32::from_be_bytes(size) as usize;
    if !(8..=limit).contains(&size) {
        return Err(invalid_data("invalid Kafka request frame size"));
    }

    let mut frame = Vec::with_capacity(size.min(8192));
    reader.take(size as u64).read_to_end(&mut frame)?;
    if frame.len() != size {
        return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    Ok(Some(frame.into()))
}

fn apis(diskless: bool, secure: bool) -> impl Iterator<Item = &'static (ApiKey, i16, i16)> {
    SUPPORTED_APIS
        .iter()
        .chain(diskless.then_some(DISKLESS_APIS).into_iter().flatten())
        .chain(secure.then_some(sasl::APIS).into_iter().flatten())
}

fn handle_frame(mut frame: Bytes, broker: &Broker, secure: bool) -> io::Result<Option<BytesMut>> {
    let mut prefix = &frame[..8];
    let key_id = prefix.get_i16();
    let version = prefix.get_i16();
    let correlation_id = prefix.get_i32();
    let &(api, min, max) = apis(broker.diskless(), secure)
        .find(|(api, _, _)| *api as i16 == key_id)
        .ok_or_else(|| invalid_data(format!("unsupported Kafka API key {key_id}")))?;

    if !(min..=max).contains(&version) {
        // New clients can start with an ApiVersions version we cannot decode.
        // Kafka specifies a version-zero response with the supported range.
        if api == ApiKey::ApiVersions {
            let response = api_versions(true, broker.diskless(), secure);
            return encode_response(api, 0, correlation_id, &response).map(Some);
        }
        return Err(invalid_data(format!(
            "unsupported version {version} for Kafka API {key_id}"
        )));
    }

    let _timer = match api {
        ApiKey::Produce => kafka_rust_core::metrics::Operation::Produce.start(),
        ApiKey::Fetch => kafka_rust_core::metrics::Operation::Fetch.start(),
        _ => None,
    };
    RequestHeader::decode(&mut frame, api.request_header_version(version)).map_err(invalid_data)?;
    let response = match api {
        ApiKey::ApiVersions => {
            let _: ApiVersionsRequest = decode_body(&mut frame, version)?;
            encode_response(
                api,
                version,
                correlation_id,
                &api_versions(false, broker.diskless(), secure),
            )
        }
        ApiKey::Metadata => encode_response(
            api,
            version,
            correlation_id,
            &metadata(decode_metadata(&frame, version)?, version, broker)?,
        ),
        ApiKey::InitProducerId => {
            let request: InitProducerIdRequest = decode_body(&mut frame, version)?;
            let result = if request.transactional_id.is_some() {
                Err(ResponseError::InvalidTxnState.code())
            } else {
                broker.init_producer()
            };
            let response = match result {
                Ok((pid, epoch)) => InitProducerIdResponse::default()
                    .with_producer_id(pid.into())
                    .with_producer_epoch(epoch),
                Err(code) => InitProducerIdResponse::default()
                    .with_error_code(code)
                    .with_producer_id((-1).into())
                    .with_producer_epoch(-1),
            };
            encode_response(api, version, correlation_id, &response)
        }
        ApiKey::CreateTopics => encode_response(
            api,
            version,
            correlation_id,
            &create_topics(decode_body(&mut frame, version)?, broker),
        ),
        ApiKey::Produce => {
            let request: ProduceRequest = decode_body(&mut frame, version)?;
            let acks = request.acks;
            let response = produce(request, broker);
            if acks == 0 {
                if response.responses.iter().any(|topic| {
                    topic
                        .partition_responses
                        .iter()
                        .any(|partition| partition.error_code != 0)
                }) {
                    return Err(invalid_data("unacknowledged Produce failed"));
                }
                return Ok(None);
            }
            encode_response(api, version, correlation_id, &response)
        }
        ApiKey::Fetch => encode_response(
            api,
            version,
            correlation_id,
            &fetch(decode_body(&mut frame, version)?, version, broker),
        ),
        ApiKey::ListOffsets => encode_response(
            api,
            version,
            correlation_id,
            &list_offsets(decode_body(&mut frame, version)?, version, broker),
        ),
        ApiKey::FindCoordinator => encode_response(
            api,
            version,
            correlation_id,
            &groups::find_coordinator(decode_body(&mut frame, version)?, version, broker),
        ),
        ApiKey::JoinGroup | ApiKey::SyncGroup | ApiKey::Heartbeat | ApiKey::LeaveGroup => {
            return classic::handle(api, version, correlation_id, &mut frame, broker);
        }
        ApiKey::OffsetCommit => encode_response(
            api,
            version,
            correlation_id,
            &groups::offset_commit(decode_body(&mut frame, version)?, broker),
        ),
        ApiKey::OffsetFetch => encode_response(
            api,
            version,
            correlation_id,
            &groups::offset_fetch(decode_body(&mut frame, version)?, version, broker),
        ),
        ApiKey::ConsumerGroupHeartbeat => encode_response(
            api,
            version,
            correlation_id,
            &modern::heartbeat(decode_body(&mut frame, version)?, version, broker),
        ),
        ApiKey::SaslHandshake | ApiKey::SaslAuthenticate => {
            return Err(invalid_data("SASL negotiation already completed"));
        }
        _ => unreachable!("every advertised API has a handler"),
    }?;
    Ok(Some(response))
}

fn decode_body<T: Decodable>(frame: &mut Bytes, version: i16) -> io::Result<T> {
    let request = T::decode(frame, version).map_err(invalid_data)?;
    if frame.has_remaining() {
        return Err(invalid_data("trailing bytes in Kafka request"));
    }
    Ok(request)
}

fn decode_metadata(frame: &Bytes, version: i16) -> io::Result<MetadataRequest> {
    let decoded = decode_body(&mut frame.clone(), version);
    let flags = if version <= 10 { 3 } else { 2 };
    // librdkafka 2.16 leaves a four-byte placeholder for the compact null
    // topic array on all-topic requests. Accept that exact body with no tags.
    if decoded.is_err()
        && version >= 9
        && frame.len() == 4 + flags + 1
        && frame.starts_with(&[0; 4])
        && frame[4..4 + flags].iter().all(|flag| *flag <= 1)
        && frame[4 + flags] == 0
    {
        return decode_body(&mut frame.slice(3..), version);
    }
    decoded
}

fn encode_response(
    api: ApiKey,
    version: i16,
    correlation_id: i32,
    response: &impl Encodable,
) -> io::Result<BytesMut> {
    let header = ResponseHeader::default().with_correlation_id(correlation_id);
    let header_version = api.response_header_version(version);
    let size = header.compute_size(header_version).map_err(invalid_data)?
        + response.compute_size(version).map_err(invalid_data)?;
    if size > MAX_RESPONSE_BYTES {
        return Err(invalid_data("Kafka response exceeds the frame size limit"));
    }

    let mut output = BytesMut::with_capacity(size);
    header
        .encode(&mut output, header_version)
        .map_err(invalid_data)?;
    response
        .encode(&mut output, version)
        .map_err(invalid_data)?;
    Ok(output)
}

fn invalid_data(error: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}

fn api_versions(unsupported_version: bool, diskless: bool, secure: bool) -> ApiVersionsResponse {
    let api_keys = apis(diskless, secure)
        .filter(|(api, _, _)| !unsupported_version || *api == ApiKey::ApiVersions)
        .map(|&(api, min, max)| {
            ApiVersion::default()
                .with_api_key(api as i16)
                .with_min_version(min)
                .with_max_version(max)
        })
        .collect();
    ApiVersionsResponse::default()
        .with_error_code(if unsupported_version {
            ResponseError::UnsupportedVersion.code()
        } else {
            0
        })
        .with_api_keys(api_keys)
}

fn metadata(
    request: MetadataRequest,
    version: i16,
    broker: &Broker,
) -> io::Result<MetadataResponse> {
    let existing = broker
        .topics()
        .map_err(|code| io::Error::other(format!("metadata unavailable ({code})")))?;
    let leadership = broker.leadership();
    let metadata_for = |t: &Topic| topic_metadata(t, broker, &leadership);
    let topics = match request.topics {
        None => existing.iter().map(metadata_for).collect(),
        Some(requested) if version == 0 && requested.is_empty() => {
            existing.iter().map(metadata_for).collect()
        }
        Some(requested) => requested
            .into_iter()
            .map(|topic| {
                let found = if topic.topic_id.is_nil() {
                    topic
                        .name
                        .as_ref()
                        .and_then(|name| existing.iter().find(|item| item.name == name.as_str()))
                } else {
                    existing.iter().find(|item| item.id == topic.topic_id)
                };
                match found {
                    Some(item) => metadata_for(item),
                    None => MetadataResponseTopic::default()
                        .with_name(topic.name)
                        .with_topic_id(topic.topic_id)
                        .with_error_code(if topic.topic_id.is_nil() {
                            ResponseError::UnknownTopicOrPartition.code()
                        } else {
                            ResponseError::UnknownTopicId.code()
                        }),
                }
            })
            .collect(),
    };

    Ok(MetadataResponse::default()
        .with_brokers(
            broker
                .nodes
                .iter()
                .map(|node| {
                    MetadataResponseBroker::default()
                        .with_node_id(node.id.into())
                        .with_host(StrBytes::from_string(node.host.clone()))
                        .with_port(node.port)
                })
                .collect(),
        )
        .with_cluster_id(Some(StrBytes::from_string(broker.cluster_id.clone())))
        .with_controller_id(leadership.leader.into())
        .with_topics(topics))
}

fn topic_metadata(
    topic: &Topic,
    broker: &Broker,
    leadership: &crate::broker::Leadership,
) -> MetadataResponseTopic {
    let partitions = (0..topic.partitions)
        .map(|partition| {
            MetadataResponsePartition::default()
                .with_partition_index(partition)
                .with_leader_id(leadership.leader.into())
                .with_leader_epoch(leadership.epoch)
                .with_replica_nodes(broker.nodes.iter().map(|n| n.id.into()).collect())
                .with_isr_nodes(leadership.isr.iter().map(|id| (*id).into()).collect())
        })
        .collect();

    MetadataResponseTopic::default()
        .with_name(Some(TopicName(StrBytes::from_string(topic.name.clone()))))
        .with_topic_id(topic.id)
        .with_partitions(partitions)
}

fn create_topics(request: CreateTopicsRequest, broker: &Broker) -> CreateTopicsResponse {
    let results = request
        .topics
        .into_iter()
        .map(|topic| {
            let result = if topic.replication_factor != -1
                && topic.replication_factor != broker.nodes.len() as i16
            {
                Err(ResponseError::InvalidReplicationFactor.code())
            } else if !topic.assignments.is_empty() {
                Err(ResponseError::InvalidReplicaAssignment.code())
            } else if topic.configs.len() > 1
                || topic.configs.iter().any(|c| {
                    c.name.as_str() != "min.insync.replicas"
                        || c.value
                            .as_ref()
                            .and_then(|v| v.as_str().parse::<usize>().ok())
                            != Some(broker.min_insync_replicas)
                })
            {
                Err(ResponseError::InvalidConfig.code())
            } else {
                broker.create(
                    topic.name.as_str(),
                    topic.num_partitions,
                    request.validate_only,
                )
            };
            let response = CreatableTopicResult::default()
                .with_name(topic.name)
                .with_error_message(None);
            match result {
                Ok(created) => response
                    .with_topic_id(created.id)
                    .with_num_partitions(created.partitions)
                    .with_replication_factor(broker.nodes.len() as i16),
                Err(error_code) => response
                    .with_error_code(error_code)
                    .with_error_message(
                        ResponseError::try_from_code(error_code)
                            .map(|error| StrBytes::from_string(error.to_string())),
                    )
                    .with_configs(None),
            }
        })
        .collect();
    CreateTopicsResponse::default().with_topics(results)
}

fn produce(request: ProduceRequest, broker: &Broker) -> ProduceResponse {
    let request_error = if !matches!(request.acks, -1..=1) {
        Some(ResponseError::InvalidRequiredAcks)
    } else if request.transactional_id.is_some() {
        Some(ResponseError::UnsupportedForMessageFormat)
    } else {
        None
    };

    // Submit all partitions before awaiting replies so a single Produce request
    // can share a durable upload even when it is the only client in the cluster.
    let mut pending = Vec::new();
    let mut records_to_append = Vec::new();
    for topic in request.topic_data {
        let mut partitions = Vec::new();
        for partition in topic.partition_data {
            let result = match (request_error, partition.records) {
                (Some(error), _) => Err(error.code()),
                (None, Some(records)) if !records.is_empty() => {
                    records_to_append.push((
                        topic.name.as_str().to_owned(),
                        partition.index,
                        records,
                    ));
                    Ok(())
                }
                _ => Err(ResponseError::InvalidRecord.code()),
            };
            partitions.push((partition.index, result));
        }
        pending.push((topic.name, partitions));
    }
    let mut appended = broker.submit(records_to_append).into_iter();
    let topics = pending
        .into_iter()
        .map(|(name, partitions)| {
            let responses = partitions
                .into_iter()
                .map(|(index, result)| {
                    let response = PartitionProduceResponse::default()
                        .with_index(index)
                        .with_base_offset(-1);
                    match result
                        .and_then(|()| appended.next().unwrap())
                        .and_then(|append| append.wait())
                    {
                        Ok(offset) => {
                            if broker.diskless() {
                                broker.wake.acknowledged(name.as_str(), index, offset);
                            }
                            response.with_base_offset(offset).with_log_start_offset(-1)
                        }
                        Err(code) => response.with_error_code(code),
                    }
                })
                .collect();
            TopicProduceResponse::default()
                .with_name(name)
                .with_partition_responses(responses)
        })
        .collect();
    ProduceResponse::default().with_responses(topics)
}

fn fetch(request: FetchRequest, version: i16, broker: &Broker) -> FetchResponse {
    // Epochs 0 and -1 are full requests. Returning session ID zero declines
    // creation of an incremental session, so every positive epoch is unknown.
    if version >= 7 && !matches!(request.session_epoch, -1 | 0) {
        return FetchResponse::default()
            .with_error_code(ResponseError::FetchSessionIdNotFound.code());
    }
    let epoch = broker.leadership().epoch;
    let max_bytes = (request.max_bytes.max(0) as usize).min(MAX_REQUEST_BYTES);
    let min_bytes = (request.min_bytes.max(0) as usize).min(max_bytes);
    let wait = Duration::from_millis(request.max_wait_ms.max(0) as u64).min(MAX_FETCH_WAIT);
    let deadline = Instant::now() + wait;

    loop {
        // Register before observing any heads, closing the read-to-sleep race.
        let ticket = broker.wake.observe(request.topics.iter().flat_map(|t| {
            t.partitions
                .iter()
                .map(move |p| (t.topic.as_str().to_owned(), p.partition))
        }));
        let mut remaining = max_bytes;
        let mut returned_data = false;
        let mut hit_limit = false;
        let mut has_errors = false;
        let responses = request
            .topics
            .iter()
            .map(|topic| {
                let partitions = topic
                    .partitions
                    .iter()
                    .map(|partition| {
                        let limit = (partition.partition_max_bytes.max(0) as usize).min(remaining);
                        let result = if i32::from(request.replica_id) != -1
                            || !matches!(request.isolation_level, 0 | 1)
                            || request.max_bytes < 0
                            || request.min_bytes < 0
                            || request.max_wait_ms < 0
                            || partition.partition_max_bytes < 0
                        {
                            Err(ResponseError::InvalidRequest.code())
                        } else if let Some(error) =
                            leader_epoch_error(partition.current_leader_epoch, epoch)
                        {
                            Err(error.code())
                        } else {
                            broker.fetch(
                                topic.topic.as_str(),
                                partition.partition,
                                partition.fetch_offset,
                                limit,
                            )
                        };
                        let response =
                            PartitionData::default().with_partition_index(partition.partition);
                        match result {
                            Ok(page) => {
                                hit_limit |= page.at_limit;
                                let mut records = page.records;
                                if returned_data && records.len() > limit {
                                    records = Vec::new();
                                    hit_limit = true;
                                }
                                remaining = remaining.saturating_sub(records.len());
                                returned_data |= !records.is_empty();
                                response
                                    .with_high_watermark(page.end)
                                    .with_last_stable_offset(page.end)
                                    .with_log_start_offset(if version >= 5 {
                                        page.start
                                    } else {
                                        -1
                                    })
                                    .with_records(Some(records.into()))
                            }
                            Err(error) => {
                                has_errors = true;
                                response.with_error_code(error).with_high_watermark(-1)
                            }
                        }
                    })
                    .collect();
                FetchableTopicResponse::default()
                    .with_topic(topic.topic.clone())
                    .with_partitions(partitions)
            })
            .collect();

        let time_left = deadline.saturating_duration_since(Instant::now());
        if has_errors || hit_limit || max_bytes - remaining >= min_bytes || time_left.is_zero() {
            return FetchResponse::default().with_responses(responses);
        }
        ticket.wait(time_left);
    }
}

fn leader_epoch_error(requested: i32, current: i32) -> Option<ResponseError> {
    if requested > current {
        Some(ResponseError::UnknownLeaderEpoch)
    } else if requested >= 0 && requested < current {
        Some(ResponseError::FencedLeaderEpoch)
    } else {
        None
    }
}

fn list_offsets(request: ListOffsetsRequest, version: i16, broker: &Broker) -> ListOffsetsResponse {
    let epoch = broker.leadership().epoch;
    let topics = request
        .topics
        .into_iter()
        .map(|topic| {
            let partitions = topic
                .partitions
                .into_iter()
                .map(|partition| {
                    let result = if i32::from(request.replica_id) != -1
                        || !matches!(request.isolation_level, 0 | 1)
                    {
                        Err(ResponseError::InvalidRequest.code())
                    } else if let Some(error) =
                        leader_epoch_error(partition.current_leader_epoch, epoch)
                    {
                        Err(error.code())
                    } else {
                        match partition.timestamp {
                            -2 => broker
                                .start_offset(topic.name.as_str(), partition.partition_index)
                                .map(|start| (-1, start)),
                            -1 => broker
                                .end_offset(topic.name.as_str(), partition.partition_index)
                                .map(|end| (-1, end)),
                            timestamp if timestamp >= 0 => broker.offset_at(
                                topic.name.as_str(),
                                partition.partition_index,
                                timestamp,
                            ),
                            _ => Err(ResponseError::InvalidRequest.code()),
                        }
                    };
                    let response = ListOffsetsPartitionResponse::default()
                        .with_partition_index(partition.partition_index);
                    match result {
                        Ok((timestamp, offset)) => response
                            .with_timestamp(timestamp)
                            .with_offset(offset)
                            .with_leader_epoch(if version >= 4 { epoch } else { -1 }),
                        Err(error) => response.with_error_code(error),
                    }
                })
                .collect();
            ListOffsetsTopicResponse::default()
                .with_name(topic.name)
                .with_partitions(partitions)
        })
        .collect();
    ListOffsetsResponse::default().with_topics(topics)
}

#[cfg(test)]
mod tests;
