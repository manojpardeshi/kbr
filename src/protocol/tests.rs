use super::*;
use bytes::BufMut;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::{FindCoordinatorRequest, OffsetCommitRequest, OffsetFetchRequest};
use kafka_protocol::protocol::encode_request_header_into_buffer;

fn request_frame(api: ApiKey, version: i16, request: &impl Encodable) -> Bytes {
    let header = RequestHeader::default()
        .with_request_api_key(api as i16)
        .with_request_api_version(version)
        .with_correlation_id(42);
    let mut frame = BytesMut::new();
    encode_request_header_into_buffer(&mut frame, &header).unwrap();
    request.encode(&mut frame, version).unwrap();
    frame.freeze()
}

fn exchange<T: Decodable>(
    api: ApiKey,
    version: i16,
    request: &impl Encodable,
    broker: &Broker,
) -> T {
    let frame = request_frame(api, version, request);
    let mut response = handle_frame(frame, broker, false)
        .unwrap()
        .unwrap()
        .freeze();
    let header =
        ResponseHeader::decode(&mut response, api.response_header_version(version)).unwrap();
    assert_eq!(header.correlation_id, 42);
    decode_body(&mut response, version).unwrap()
}

fn open_broker(dir: &tempfile::TempDir) -> Broker {
    Broker::open(dir.path(), 1024, "127.0.0.1".into(), 9092).unwrap()
}

#[test]
fn negotiates_versions_and_falls_back_for_newer_clients() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    let request = ApiVersionsRequest::default()
        .with_client_software_name(StrBytes::from_static_str("test"))
        .with_client_software_version(StrBytes::from_static_str("1"));
    let response: ApiVersionsResponse = exchange(ApiKey::ApiVersions, 4, &request, &broker);
    assert_eq!(response.error_code, 0);
    assert_eq!(
        response.api_keys,
        api_versions(false, false, false).api_keys
    );

    let mut newer = BytesMut::new();
    newer.put_i16(ApiKey::ApiVersions as i16);
    newer.put_i16(5);
    newer.put_i32(7);
    let mut response = handle_frame(newer.freeze(), &broker, false)
        .unwrap()
        .unwrap()
        .freeze();
    let header = ResponseHeader::decode(&mut response, 0).unwrap();
    assert_eq!(header.correlation_id, 7);
    let fallback: ApiVersionsResponse = decode_body(&mut response, 0).unwrap();
    assert_eq!(
        fallback.error_code,
        ResponseError::UnsupportedVersion.code()
    );
    assert_eq!(fallback.api_keys.len(), 1);
    assert_eq!(fallback.api_keys[0].api_key, ApiKey::ApiVersions as i16);
    assert_eq!(fallback.api_keys[0].max_version, 4);
}

#[test]
fn consumer_group_api_versions_are_diskless_only() {
    let local = api_versions(false, false, false);
    let diskless = api_versions(false, true, false);
    for (api, min, max) in [
        (ApiKey::FindCoordinator, 0, 4),
        (ApiKey::JoinGroup, 0, 9),
        (ApiKey::SyncGroup, 0, 5),
        (ApiKey::Heartbeat, 0, 4),
        (ApiKey::LeaveGroup, 0, 5),
        (ApiKey::OffsetCommit, 2, 9),
        (ApiKey::OffsetFetch, 2, 9),
        (ApiKey::InitProducerId, 0, 2),
        (ApiKey::ConsumerGroupHeartbeat, 0, 1),
    ] {
        assert!(!local.api_keys.iter().any(|key| key.api_key == api as i16));
        let advertised = diskless
            .api_keys
            .iter()
            .find(|key| key.api_key == api as i16)
            .unwrap();
        assert_eq!((advertised.min_version, advertised.max_version), (min, max));
    }

    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    for frame in [
        request_frame(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default(),
        ),
        request_frame(ApiKey::OffsetCommit, 9, &OffsetCommitRequest::default()),
        request_frame(ApiKey::OffsetFetch, 9, &OffsetFetchRequest::default()),
    ] {
        assert_eq!(
            handle_frame(frame, &broker, false).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
}

#[test]
fn find_coordinator_returns_the_listener_for_each_group_key() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::open(dir.path(), 1024, "broker.example".into(), 19_093).unwrap();
    let request = FindCoordinatorRequest::default().with_coordinator_keys(vec![
        StrBytes::from_static_str("first"),
        StrBytes::from_static_str("second"),
    ]);
    let response = groups::find_coordinator(request.clone(), 4, &broker);
    assert_eq!(response.coordinators.len(), 2);
    for (result, key) in response.coordinators.iter().zip(&request.coordinator_keys) {
        assert_eq!(result.error_code, 0);
        assert_eq!(&result.key, key);
        assert_eq!(i32::from(result.node_id), 1);
        assert_eq!(result.host.as_str(), "broker.example");
        assert_eq!(result.port, 19_093);
    }

    let response = groups::find_coordinator(request.with_key_type(1), 4, &broker);
    assert!(response.coordinators.iter().all(|result| {
        result.error_code == ResponseError::UnsupportedVersion.code()
            && i32::from(result.node_id) == -1
    }));

    for version in 0..=3 {
        let request = FindCoordinatorRequest::default().with_key(StrBytes::from_static_str("one"));
        let response = groups::find_coordinator(request, version, &broker);
        let mut response = encode_response(ApiKey::FindCoordinator, version, 42, &response)
            .unwrap()
            .freeze();
        ResponseHeader::decode(
            &mut response,
            ApiKey::FindCoordinator.response_header_version(version),
        )
        .unwrap();
        let response: kafka_protocol::messages::FindCoordinatorResponse =
            decode_body(&mut response, version).unwrap();
        assert_eq!(response.error_code, 0);
        assert_eq!(i32::from(response.node_id), 1);
        assert_eq!(response.host.as_str(), "broker.example");
        assert_eq!(response.port, 19_093);
    }
}

#[test]
fn older_topic_api_versions_encode_their_own_wire_fields() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    for version in 2..=7 {
        let name = TopicName(StrBytes::from_string(format!("topic-{version}")));
        let request = CreateTopicsRequest::default().with_topics(vec![
            CreatableTopic::default()
                .with_name(name)
                .with_num_partitions(1)
                .with_replication_factor(1),
        ]);
        let count = broker.topics().unwrap().len();
        let dry_run: CreateTopicsResponse = exchange(
            ApiKey::CreateTopics,
            version,
            &request.clone().with_validate_only(true),
            &broker,
        );
        assert_eq!(dry_run.topics[0].error_code, 0);
        assert_eq!(broker.topics().unwrap().len(), count);
        let created: CreateTopicsResponse =
            exchange(ApiKey::CreateTopics, version, &request, &broker);
        assert_eq!(created.topics[0].error_code, 0);
        assert_eq!(
            created.topics[0].num_partitions,
            if version >= 5 { 1 } else { -1 }
        );
        assert_eq!(created.topics[0].topic_id.is_nil(), version < 7);
        let duplicate: CreateTopicsResponse =
            exchange(ApiKey::CreateTopics, version, &request, &broker);
        assert_eq!(
            duplicate.topics[0].error_code,
            ResponseError::TopicAlreadyExists.code()
        );
    }
    for version in 0..=12 {
        let mut request = MetadataRequest::default();
        if version != 0 {
            request.topics = None;
        }
        let metadata: MetadataResponse = exchange(ApiKey::Metadata, version, &request, &broker);
        assert_eq!(metadata.topics.len(), 6);
        assert_eq!(metadata.brokers[0].port, 9092);
    }

    let name = TopicName(StrBytes::from_static_str("topic-2"));
    let request = ListOffsetsRequest::default()
        .with_replica_id((-1).into())
        .with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(name.clone())
                .with_partitions(vec![ListOffsetsPartition::default().with_timestamp(-1)]),
        ]);
    for version in 1..=6 {
        let response: ListOffsetsResponse =
            exchange(ApiKey::ListOffsets, version, &request, &broker);
        assert_eq!(response.topics[0].partitions[0].error_code, 0);
        assert_eq!(response.topics[0].partitions[0].offset, 0);
    }

    let request = FetchRequest::default().with_topics(vec![
        FetchTopic::default().with_topic(name).with_partitions(vec![
            FetchPartition::default().with_partition_max_bytes(1024),
        ]),
    ]);
    for version in 4..=10 {
        let mut request = request.clone();
        if version >= 7 {
            request.session_epoch = 0;
        }
        let response: FetchResponse = exchange(ApiKey::Fetch, version, &request, &broker);
        assert_eq!(response.error_code, 0);
        assert_eq!(response.session_id, 0);
        let partition = &response.responses[0].partitions[0];
        assert_eq!(partition.error_code, 0);
        assert_eq!(
            partition.log_start_offset,
            if version >= 5 { 0 } else { -1 }
        );
    }

    let stale_session = request.clone().with_session_id(42).with_session_epoch(1);
    let response: FetchResponse = exchange(ApiKey::Fetch, 7, &stale_session, &broker);
    assert_eq!(
        response.error_code,
        ResponseError::FetchSessionIdNotFound.code()
    );

    let closing_session = stale_session.with_session_epoch(-1);
    let response: FetchResponse = exchange(ApiKey::Fetch, 10, &closing_session, &broker);
    assert_eq!(response.error_code, 0);
    assert_eq!(response.session_id, 0);
    assert_eq!(response.responses.len(), 1);

    let mut future_epoch = request;
    future_epoch.topics[0].partitions[0].current_leader_epoch = broker.leadership().epoch + 1;
    let response: FetchResponse = exchange(ApiKey::Fetch, 9, &future_epoch, &broker);
    assert_eq!(
        response.responses[0].partitions[0].error_code,
        ResponseError::UnknownLeaderEpoch.code()
    );
}

#[test]
fn metadata_accepts_librdkafka_padded_null_topic_array() {
    for (version, body) in [
        (9, &b"\0\0\0\0\x01\0\0\0"[..]),
        (12, &b"\0\0\0\0\x01\0\0"[..]),
    ] {
        let request = decode_metadata(&Bytes::from_static(body), version).unwrap();
        assert!(request.topics.is_none());
        assert!(request.allow_auto_topic_creation);
        assert!(!request.include_cluster_authorized_operations);
        assert!(!request.include_topic_authorized_operations);
    }

    let canonical = Bytes::from_static(b"\0\0\0\x01\x01\x01\x09");
    let request = decode_metadata(&canonical, 12).unwrap();
    assert_eq!(request.unknown_tagged_fields[&1].as_ref(), &[9]);

    let invalid = Bytes::from_static(b"\0\0\0\0\x01\0\x07");
    assert_eq!(
        decode_metadata(&invalid, 12).unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn offset_commit_rejects_per_commit_retention() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    let request = OffsetCommitRequest::default()
        .with_retention_time_ms(1000)
        .with_topics(vec![OffsetCommitRequestTopic::default().with_partitions(
            vec![OffsetCommitRequestPartition::default().with_partition_index(3)],
        )]);
    let response = groups::offset_commit(request, &broker);
    let partition = &response.topics[0].partitions[0];
    assert_eq!(partition.partition_index, 3);
    assert_eq!(
        partition.error_code,
        ResponseError::UnsupportedVersion.code()
    );
}

#[test]
fn rejects_invalid_or_incomplete_frames() {
    assert!(
        read_frame(&mut &[][..], MAX_REQUEST_BYTES)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        read_frame(&mut &(-1_i32).to_be_bytes()[..], MAX_REQUEST_BYTES)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        read_frame(
            &mut &(MAX_REQUEST_BYTES as i32 + 1).to_be_bytes()[..],
            MAX_REQUEST_BYTES
        )
        .unwrap_err()
        .kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        read_frame(&mut &[0, 0, 0, 8, 0, 0][..], MAX_REQUEST_BYTES)
            .unwrap_err()
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn explicit_topic_creation_and_offset_errors() {
    let dir = tempfile::tempdir().unwrap();
    let broker = open_broker(&dir);
    let name = TopicName(StrBytes::from_static_str("example"));
    let create = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(name.clone())
            .with_num_partitions(2)
            .with_replication_factor(1),
    ]);
    let dry_run: CreateTopicsResponse = exchange(
        ApiKey::CreateTopics,
        7,
        &create.clone().with_validate_only(true),
        &broker,
    );
    assert_eq!(dry_run.topics[0].error_code, 0);
    assert!(broker.topics().unwrap().is_empty());

    let created: CreateTopicsResponse = exchange(ApiKey::CreateTopics, 7, &create, &broker);
    assert_eq!(created.topics[0].error_code, 0);
    assert_eq!(created.topics[0].num_partitions, 2);
    let duplicate: CreateTopicsResponse = exchange(ApiKey::CreateTopics, 7, &create, &broker);
    assert_eq!(
        duplicate.topics[0].error_code,
        ResponseError::TopicAlreadyExists.code()
    );

    let metadata: MetadataResponse = exchange(
        ApiKey::Metadata,
        12,
        &MetadataRequest::default().with_topics(None),
        &broker,
    );
    assert_eq!(metadata.topics[0].topic_id, created.topics[0].topic_id);
    assert_eq!(metadata.topics[0].partitions.len(), 2);
    assert_eq!(metadata.brokers[0].port, 9092);

    let request = ListOffsetsRequest::default()
        .with_replica_id((-1).into())
        .with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(name)
                .with_partitions(vec![
                    ListOffsetsPartition::default()
                        .with_partition_index(0)
                        .with_timestamp(-1),
                    ListOffsetsPartition::default()
                        .with_partition_index(1)
                        .with_timestamp(137),
                    ListOffsetsPartition::default()
                        .with_partition_index(2)
                        .with_timestamp(-2),
                ]),
        ]);
    let response: ListOffsetsResponse = exchange(ApiKey::ListOffsets, 6, &request, &broker);
    let partitions = &response.topics[0].partitions;
    assert_eq!(partitions[0].offset, 0);
    assert_eq!((partitions[1].timestamp, partitions[1].offset), (-1, -1));
    assert_eq!(
        partitions[2].error_code,
        ResponseError::UnknownTopicOrPartition.code()
    );
}
