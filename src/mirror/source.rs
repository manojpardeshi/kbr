mod transport;
use std::collections::{BTreeMap, HashMap};
use std::fmt::Display;
use std::io::{self, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};
use transport::{Connection, Security};

use bytes::{Buf, Bytes, BytesMut};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::fetch_response::PartitionData;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    ApiKey, DescribeConfigsRequest, DescribeConfigsResponse, FetchRequest, FetchResponse,
    ListOffsetsRequest, ListOffsetsResponse, MetadataRequest, MetadataResponse, RequestHeader,
    ResponseHeader, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::storage::batch;

const METADATA_VERSION: i16 = 12;
const LIST_OFFSETS_VERSION: i16 = 6;
const DESCRIBE_CONFIGS_VERSION: i16 = 4;
const FETCH_VERSION: i16 = 13;
const TOPIC_RESOURCE: i8 = 2;
const EARLIEST: i64 = -2;
const LATEST: i64 = -1;
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const FETCH_BYTES: i32 = 4 * 1024 * 1024;
const MAX_FRAME: usize = 128 * 1024 * 1024 + 1024;

pub(super) struct Source {
    pub cluster_id: String,
    pub topic_id: Uuid,
    bootstrap: Vec<String>,
    topic: TopicName,
    partitions: Vec<Leader>,
    first_partition: usize,
    observed: Vec<Option<(i64, i64)>>,
    wire: Wire,
}

struct Leader {
    address: String,
    epoch: i32,
}

struct Metadata {
    cluster_id: String,
    topic_id: Uuid,
    partitions: Vec<Leader>,
}

#[derive(Debug)]
struct UnavailableOffset {
    partition: i32,
    offset: i64,
}

impl Display for UnavailableOffset {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "upstream partition {} offset {} is out of range",
            self.partition, self.offset
        )
    }
}

impl std::error::Error for UnavailableOffset {}

impl Source {
    pub fn open(bootstrap: &str, topic: &str) -> io::Result<Self> {
        let bootstrap: Vec<String> = bootstrap.split(',').map(|s| s.trim().to_owned()).collect();
        if bootstrap.iter().any(String::is_empty) || topic.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mirror requires Kafka host:port endpoints and a source topic",
            ));
        }
        let topic = TopicName(StrBytes::from_string(topic.to_owned()));
        let mut wire = Wire {
            security: Security::from_env()?,
            ..Wire::default()
        };
        let metadata = metadata(&mut wire, &bootstrap, &topic)?;
        let mut source = Self {
            cluster_id: metadata.cluster_id,
            topic_id: metadata.topic_id,
            bootstrap,
            topic,
            first_partition: 0,
            observed: vec![None; metadata.partitions.len()],
            partitions: metadata.partitions,
            wire,
        };
        source.check_cleanup_policy()?;
        source.refresh()?;
        Ok(source)
    }

    fn refresh(&mut self) -> io::Result<()> {
        let current = metadata(&mut self.wire, &self.bootstrap, &self.topic)?;
        if current.cluster_id != self.cluster_id || current.topic_id != self.topic_id {
            return Err(invalid("upstream cluster or topic identity changed"));
        }
        if current.partitions.len() != self.partitions.len() {
            return Err(invalid("upstream topic partition count changed"));
        }
        for (previous, current) in self.partitions.iter().zip(&current.partitions) {
            if current.epoch < previous.epoch {
                return Err(invalid("upstream partition leader epoch regressed"));
            }
        }
        self.partitions = current.partitions;
        self.wire.streams.retain(|address, _| {
            self.bootstrap.contains(address)
                || self
                    .partitions
                    .iter()
                    .any(|leader| leader.address == *address)
        });
        Ok(())
    }

    fn check_cleanup_policy(&mut self) -> io::Result<()> {
        let policy = StrBytes::from_static_str("cleanup.policy");
        let request = DescribeConfigsRequest::default().with_resources(vec![
            DescribeConfigsResource::default()
                .with_resource_type(TOPIC_RESOURCE)
                .with_resource_name(self.topic.0.clone())
                .with_configuration_keys(Some(vec![policy.clone()])),
        ]);
        let response: DescribeConfigsResponse = self.wire.rpc(
            &self.partitions[0].address,
            ApiKey::DescribeConfigs,
            DESCRIBE_CONFIGS_VERSION,
            &request,
        )?;
        honor_throttle(response.throttle_time_ms);
        let [result] = response.results.as_slice() else {
            return Err(invalid(
                "upstream DescribeConfigs returned an unexpected resource count",
            ));
        };
        check_error("DescribeConfigs", result.error_code)?;
        if result.resource_type != TOPIC_RESOURCE || result.resource_name != self.topic.0 {
            return Err(invalid("upstream DescribeConfigs returned the wrong topic"));
        }
        let [config] = result.configs.as_slice() else {
            return Err(invalid(
                "upstream DescribeConfigs did not return cleanup.policy",
            ));
        };
        if config.name != policy || config.value.as_ref().map(StrBytes::as_str) != Some("delete") {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "the upstream topic must have cleanup.policy=delete",
            ));
        }
        Ok(())
    }

    pub fn bounds(&mut self) -> io::Result<Vec<(i64, i64)>> {
        self.bounds_around(|| Ok(())).map(|(bounds, ())| bounds)
    }

    /// Take all lower bounds before the sample and all upper bounds after it.
    /// An active mirror can never appear ahead solely because its catalog head
    /// was sampled after a stale source end.
    pub fn bounds_around<T>(
        &mut self,
        sample: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<(Vec<(i64, i64)>, T)> {
        self.refresh()?;
        self.check_cleanup_policy()?;
        let lower = self.list_offsets(EARLIEST)?;
        let sampled = sample()?;
        let upper = self.list_offsets(LATEST)?;
        // ListOffsets identifies topics by name. Fence the preceding calls with UUID checks.
        self.refresh()?;
        let bounds: Vec<_> = lower.into_iter().zip(upper).collect();
        for (index, &(start, end)) in bounds.iter().enumerate() {
            self.check_window(index, start, end)?;
        }
        for (observed, &bounds) in self.observed.iter_mut().zip(&bounds) {
            *observed = Some(bounds);
        }
        Ok((bounds, sampled))
    }

    fn list_offsets(&mut self, timestamp: i64) -> io::Result<Vec<i64>> {
        let mut by_broker = BTreeMap::<&str, Vec<ListOffsetsPartition>>::new();
        for (index, leader) in self.partitions.iter().enumerate() {
            by_broker.entry(&leader.address).or_default().push(
                ListOffsetsPartition::default()
                    .with_partition_index(index as i32)
                    .with_current_leader_epoch(leader.epoch)
                    .with_timestamp(timestamp),
            );
        }
        let mut offsets = vec![None; self.partitions.len()];
        for (address, partitions) in by_broker {
            let partition_count = partitions.len();
            let request = ListOffsetsRequest::default()
                .with_replica_id((-1).into())
                .with_topics(vec![
                    ListOffsetsTopic::default()
                        .with_name(self.topic.clone())
                        .with_partitions(partitions),
                ]);
            let response: ListOffsetsResponse =
                self.wire
                    .rpc(address, ApiKey::ListOffsets, LIST_OFFSETS_VERSION, &request)?;
            honor_throttle(response.throttle_time_ms);
            let [topic] = response.topics.as_slice() else {
                return Err(invalid(
                    "upstream ListOffsets returned an unexpected topic count",
                ));
            };
            if topic.name != self.topic || topic.partitions.len() != partition_count {
                return Err(invalid(
                    "upstream ListOffsets returned unexpected partitions",
                ));
            }
            for partition in &topic.partitions {
                check_error("ListOffsets", partition.error_code)?;
                if partition.offset == -1 {
                    return Err(retry("upstream ListOffsets has no offset yet"));
                }
                let index = partition.partition_index as usize;
                if self
                    .partitions
                    .get(index)
                    .map(|leader| leader.address.as_str())
                    != Some(address)
                    || offsets[index].replace(partition.offset).is_some()
                {
                    return Err(invalid(
                        "upstream ListOffsets returned an unexpected partition",
                    ));
                }
            }
        }
        offsets
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| invalid("upstream ListOffsets omitted a partition"))
    }

    fn check_window(&self, index: usize, start: i64, end: i64) -> io::Result<()> {
        if start < 0 || end < start {
            return Err(invalid(format!(
                "upstream partition {index} reported an invalid offset range {start}..{end}"
            )));
        }
        if let Some((previous_start, previous_end)) = self.observed[index]
            && (start < previous_start || end < previous_end)
        {
            return Err(invalid(format!(
                "upstream partition {index} offset range regressed from {previous_start}..{previous_end} to {start}..{end}"
            )));
        }
        Ok(())
    }

    /// DeleteRecords may retain only the suffix of a dense batch. A new mirror
    /// starts at the next complete batch. Never round an existing catalog cursor.
    pub fn bootstrap_bounds(&mut self, bounds: &[(i64, i64)]) -> io::Result<Vec<(i64, i64)>> {
        let mut aligned = Vec::with_capacity(bounds.len());
        for (index, &(earliest, _)) in bounds.iter().enumerate() {
            // Probe separately so a large first batch on one partition cannot consume
            // the response budget and hide another partition's first batch.
            let mut fetched = self.fetch_grouped(&[(index as i32, earliest, None)], 0, true)?;
            let (_, batches) = fetched.pop().unwrap();
            let (_, high) = self.observed[index].unwrap();
            let mut start = earliest;
            if let Some(first) = batches.first() {
                let base = i64::from_be_bytes(first[..8].try_into().unwrap());
                if base < earliest {
                    let summary = batch::validate(first, |_, _| {})?;
                    start = base
                        .checked_add(i64::from(summary.count))
                        .ok_or_else(|| invalid("upstream batch offset overflow"))?;
                }
            }
            aligned.push((start, high));
        }
        Ok(aligned)
    }

    pub fn verify_tail(
        &mut self,
        partition: i32,
        base: i64,
        next: i64,
        digest: &[u8; 32],
    ) -> io::Result<()> {
        match self.fetch_many(&[(partition, base, None)], 500) {
            Ok(fetched) => {
                if !fetched[0]
                    .1
                    .first()
                    .is_some_and(|bytes| Sha256::digest(bytes)[..] == *digest)
                {
                    return Err(invalid(format!(
                        "source history differs at {}-{partition} offset {base}",
                        self.topic.as_str()
                    )));
                }
                Ok(())
            }
            Err(error)
                if error
                    .get_ref()
                    .is_some_and(|cause| cause.is::<UnavailableOffset>()) =>
            {
                // DeleteRecords can pass the last committed batch between ListOffsets
                // and Fetch. Recheck the UUID-fenced bounds once. Only the digest
                // probe may disappear; never move the durable ingestion cursor.
                let (start, end) = self.bounds()?[partition as usize];
                if next < start {
                    return Err(invalid(format!(
                        "source retention gap in {}[{partition}]: mirror needs {next}, earliest is {start}",
                        self.topic.as_str()
                    )));
                }
                if next > end {
                    return Err(invalid(format!(
                        "source truncated in {}[{partition}]: mirror head is {next}, source end is {end}",
                        self.topic.as_str()
                    )));
                }
                if base >= start {
                    return Err(error);
                }
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    pub fn fetch_many(
        &mut self,
        cursors: &[(i32, i64, Option<i32>)],
        max_wait_ms: i32,
    ) -> io::Result<Vec<(i32, Vec<Bytes>)>> {
        self.fetch_grouped(cursors, max_wait_ms, false)
    }

    fn fetch_grouped(
        &mut self,
        cursors: &[(i32, i64, Option<i32>)],
        max_wait_ms: i32,
        bootstrap: bool,
    ) -> io::Result<Vec<(i32, Vec<Bytes>)>> {
        let mut by_leader = BTreeMap::<String, Vec<FetchPartition>>::new();
        for &(partition, offset, last_epoch) in cursors {
            let leader = self
                .partitions
                .get(partition as usize)
                .ok_or_else(|| invalid(format!("unknown upstream partition {partition}")))?;
            if last_epoch.is_some_and(|epoch| epoch < 0 || epoch > leader.epoch) {
                return Err(invalid(format!(
                    "cannot verify upstream partition {partition} at offset {offset} with last fetched epoch {last_epoch:?}"
                )));
            }
            by_leader.entry(leader.address.clone()).or_default().push(
                FetchPartition::default()
                    .with_partition(partition)
                    .with_current_leader_epoch(leader.epoch)
                    .with_fetch_offset(offset)
                    .with_last_fetched_epoch(last_epoch.unwrap_or(-1))
                    .with_partition_max_bytes(FETCH_BYTES),
            );
        }

        let mut result = Vec::with_capacity(cursors.len());
        let mut missing_records = false;
        let rotation = self.first_partition;
        if cursors.len() > 1 {
            self.first_partition = self.first_partition.wrapping_add(1);
        }
        let poll_start = Instant::now();
        for (broker, (address, mut partitions)) in by_leader.into_iter().enumerate() {
            // Idle leaders share the caller's long-poll or remaining object linger
            // budget. Serial requests must not each consume that whole interval.
            let wait = if broker == 0 {
                max_wait_ms
            } else {
                let elapsed = i32::try_from(poll_start.elapsed().as_millis()).unwrap_or(i32::MAX);
                max_wait_ms.saturating_sub(elapsed).max(0)
            };
            // Fetch applies its overall byte limit in request order. Give every
            // partition a turn even when a hot partition fills the entire reply.
            let first = rotation % partitions.len();
            partitions.rotate_left(first);
            let mut expected: HashMap<_, _> = partitions
                .iter()
                .map(|p| (p.partition, p.fetch_offset))
                .collect();
            let request = FetchRequest::default()
                .with_max_wait_ms(wait)
                .with_min_bytes(1)
                .with_max_bytes(FETCH_BYTES)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic_id(self.topic_id)
                        .with_partitions(partitions),
                ]);
            // Use a sessionless read-uncommitted Fetch so transaction/control batches
            // remain visible for rejection.
            let response: FetchResponse =
                self.wire
                    .rpc(&address, ApiKey::Fetch, FETCH_VERSION, &request)?;
            honor_throttle(response.throttle_time_ms);
            check_error("Fetch", response.error_code)?;
            if response.responses.is_empty() {
                return Err(retry("upstream Fetch returned no partitions"));
            }
            if response.responses.len() != 1 {
                return Err(invalid("upstream Fetch returned an unexpected topic count"));
            }
            let topic = response.responses.into_iter().next().unwrap();
            if topic.topic_id != self.topic_id {
                return Err(invalid("upstream Fetch returned the wrong topic UUID"));
            }
            if topic.partitions.is_empty() {
                return Err(retry("upstream Fetch returned no partitions"));
            }
            for data in topic.partitions {
                let partition = data.partition_index;
                let offset = expected
                    .remove(&partition)
                    .ok_or_else(|| invalid("upstream Fetch returned an unexpected partition"))?;
                let batches = self.decode_partition(data, offset, bootstrap)?;
                let (_, high) = self.observed[partition as usize].unwrap();
                missing_records |= batches.is_empty() && offset < high;
                result.push((partition, batches));
            }
            if !expected.is_empty() {
                return Err(invalid("upstream Fetch omitted a requested partition"));
            }
        }
        // A Kafka response may devote its byte budget to one busy partition.
        // Publish what we did receive. Back off if none of the promised data arrived.
        if missing_records && result.iter().all(|(_, batches)| batches.is_empty()) {
            return Err(retry(
                "upstream Fetch returned no records below the high watermark",
            ));
        }
        Ok(result)
    }

    fn decode_partition(
        &mut self,
        data: PartitionData,
        offset: i64,
        bootstrap: bool,
    ) -> io::Result<Vec<Bytes>> {
        let partition = data.partition_index;
        let out_of_range = data.error_code == ResponseError::OffsetOutOfRange.code();
        if !out_of_range {
            check_error("Fetch partition", data.error_code)?;
        }
        if data.diverging_epoch.epoch != -1 || data.diverging_epoch.end_offset != -1 {
            return Err(invalid(format!(
                "upstream partition {partition} diverged at epoch {} ending at offset {} while fetching offset {offset}",
                data.diverging_epoch.epoch, data.diverging_epoch.end_offset
            )));
        }
        if out_of_range {
            if bootstrap {
                return Err(retry(
                    "source retention advanced while probing a new mirror",
                ));
            }
            return Err(unavailable_offset(&data, offset));
        }
        let index = partition as usize;
        let start = data.log_start_offset;
        let end = data.high_watermark;
        self.check_window(index, start, end)?;
        if bootstrap && start > offset {
            return Err(retry(
                "source retention advanced while probing a new mirror",
            ));
        }
        if start > offset {
            self.observed[index] = Some((start, end));
            return Err(unavailable_offset(&data, offset));
        }
        if !(start..=end).contains(&offset) {
            return Err(invalid(format!(
                "upstream partition {partition} offset {offset} is outside retained range {start}..{end}"
            )));
        }
        let batches = split_batches(data.records.unwrap_or_default(), offset, end, bootstrap)?;
        self.observed[index] = Some((start, end));
        Ok(batches)
    }
}

fn unavailable_offset(data: &PartitionData, offset: i64) -> io::Error {
    if data
        .records
        .as_ref()
        .is_some_and(|records| !records.is_empty())
    {
        return invalid("upstream out-of-range Fetch included unexpected record bytes");
    }
    io::Error::new(
        io::ErrorKind::InvalidData,
        UnavailableOffset {
            partition: data.partition_index,
            offset,
        },
    )
}

fn split_batches(
    mut records: Bytes,
    offset: i64,
    high_watermark: i64,
    bootstrap: bool,
) -> io::Result<Vec<Bytes>> {
    let mut batches = Vec::new();
    let mut next = offset;
    while records.has_remaining() && next < high_watermark {
        // Kafka can slice the log at max_bytes, leaving a partial final batch.
        // Return the complete prefix so the following Fetch starts at that batch.
        if !batches.is_empty() && records.len() < batch::PREFIX {
            break;
        }
        let length = batch::length(&records)?;
        if records.len() < length {
            if !batches.is_empty() {
                break;
            }
            return Err(invalid("upstream Fetch returned a partial record batch"));
        }
        if records[16] != 2 {
            return Err(invalid("upstream Fetch returned a non-magic-2 batch"));
        }
        let source = records.split_to(length);
        let start = i64::from_be_bytes(source[..8].try_into().unwrap());
        let delta = i32::from_be_bytes(source[23..27].try_into().unwrap());
        let count = i32::from_be_bytes(source[57..61].try_into().unwrap());
        let end = start
            .checked_add(i64::from(count))
            .ok_or_else(|| invalid("upstream batch offset overflow"))?;
        let overlaps_start =
            bootstrap && batches.is_empty() && start >= 0 && start < next && next < end;
        if (start != next && !overlaps_start) || count <= 0 || delta != count - 1 {
            return Err(invalid(format!(
                "upstream batch at offset {start} is sparse or does not begin at cursor {next}"
            )));
        }
        let attributes = u16::from_be_bytes(source[21..23].try_into().unwrap());
        if attributes & 0x30 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("upstream transactional or control batch at offset {start}"),
            ));
        }
        next = end;
        if next > high_watermark {
            return Err(invalid("upstream high watermark splits a record batch"));
        }
        batches.push(source);
    }
    Ok(batches)
}

fn metadata(wire: &mut Wire, bootstrap: &[String], name: &TopicName) -> io::Result<Metadata> {
    let request = MetadataRequest::default()
        .with_allow_auto_topic_creation(false)
        .with_topics(Some(vec![
            MetadataRequestTopic::default().with_name(Some(name.clone())),
        ]));
    let mut last_error = None;
    for address in bootstrap {
        match wire
            .rpc::<MetadataResponse>(address, ApiKey::Metadata, METADATA_VERSION, &request)
            .and_then(|r| decode_metadata(r, name))
        {
            Ok(current) => return Ok(current),
            Err(error) if retryable(&error) => last_error = Some(error),
            Err(error) => return Err(error),
        }
    }
    Err(last_error.unwrap_or_else(|| invalid("no upstream bootstrap broker")))
}

fn decode_metadata(response: MetadataResponse, name: &TopicName) -> io::Result<Metadata> {
    honor_throttle(response.throttle_time_ms);
    let cluster_id = response
        .cluster_id
        .filter(|id| !id.as_str().is_empty())
        .ok_or_else(|| invalid("upstream Metadata omitted the cluster ID"))?
        .as_str()
        .to_owned();
    let [topic] = response.topics.as_slice() else {
        return Err(invalid(
            "upstream Metadata returned an unexpected topic count",
        ));
    };
    check_error("Metadata topic", topic.error_code)?;
    if topic.name.as_ref() != Some(name) || topic.topic_id.is_nil() {
        return Err(invalid(
            "upstream Metadata omitted the requested topic identity",
        ));
    }
    let mut addresses = HashMap::new();
    for broker in response.brokers {
        let host = broker.host.as_str();
        let port = u16::try_from(broker.port)
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| invalid("upstream Metadata advertised an invalid broker port"))?;
        if host.is_empty() {
            return Err(invalid(
                "upstream Metadata advertised an empty broker hostname",
            ));
        }
        let address = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        if addresses.insert(broker.node_id.0, address).is_some() {
            return Err(invalid(
                "upstream Metadata advertised a duplicate broker ID",
            ));
        }
    }
    let mut partitions: Vec<_> = topic.partitions.iter().collect();
    partitions.sort_unstable_by_key(|partition| partition.partition_index);
    if partitions.is_empty() {
        return Err(invalid("upstream topic has no partitions"));
    }
    let partitions = partitions
        .into_iter()
        .enumerate()
        .map(|(index, partition)| {
            check_error("Metadata partition", partition.error_code)?;
            if partition.leader_id.0 < 0 || partition.leader_epoch < 0 {
                return Err(retry("upstream partition is electing a leader"));
            }
            if partition.partition_index as usize != index {
                return Err(invalid(
                    "upstream Metadata returned an invalid partition or leader epoch",
                ));
            }
            let address = addresses
                .get(&partition.leader_id.0)
                .ok_or_else(|| retry("upstream Metadata omitted a partition leader endpoint"))?
                .clone();
            Ok(Leader {
                address,
                epoch: partition.leader_epoch,
            })
        })
        .collect::<io::Result<Vec<_>>>()?;
    Ok(Metadata {
        cluster_id,
        topic_id: topic.topic_id,
        partitions,
    })
}

#[derive(Default)]
struct Wire {
    streams: HashMap<String, Connection>,
    correlation: i32,
    security: Security,
}

impl Wire {
    fn rpc<T: Decodable>(
        &mut self,
        address: &str,
        api: ApiKey,
        version: i16,
        request: &impl Encodable,
    ) -> io::Result<T> {
        self.correlation = self.correlation.wrapping_add(1);
        let correlation = self.correlation;
        self.exchange(address, api, version, correlation, request)
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("upstream {api:?} at {address}: {error}"),
                )
            })
    }

    fn exchange<T: Decodable>(
        &mut self,
        address: &str,
        api: ApiKey,
        version: i16,
        correlation: i32,
        request: &impl Encodable,
    ) -> io::Result<T> {
        let frame = encode_request(api, version, correlation, request)?;
        if let Some(stream) = self.streams.get_mut(address) {
            let result = exchange(
                stream,
                &frame,
                api,
                version,
                correlation,
                Instant::now() + IO_TIMEOUT,
            );
            if result.is_err() {
                self.streams.remove(address);
            }
            if !result
                .as_ref()
                .is_err_and(|error| stale_connection(error.kind()))
            {
                return result;
            }
        }
        let deadline = Instant::now() + IO_TIMEOUT;
        let mut stream = self.security.connect(address, deadline)?;
        let result = exchange(&mut stream, &frame, api, version, correlation, deadline)?;
        self.streams.insert(address.to_owned(), stream);
        Ok(result)
    }
}

fn stale_connection(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::NotConnected
            | io::ErrorKind::TimedOut
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::WriteZero
    )
}

fn encode_request(
    api: ApiKey,
    version: i16,
    correlation: i32,
    request: &impl Encodable,
) -> io::Result<BytesMut> {
    let header = RequestHeader::default()
        .with_request_api_key(api as i16)
        .with_request_api_version(version)
        .with_correlation_id(correlation)
        .with_client_id(Some(StrBytes::from_static_str("kbr-mirror")));
    let mut frame = BytesMut::new();
    frame.extend_from_slice(&[0; 4]);
    header
        .encode(&mut frame, api.request_header_version(version))
        .map_err(invalid)?;
    request.encode(&mut frame, version).map_err(invalid)?;
    let size = i32::try_from(frame.len() - 4).map_err(invalid)?;
    frame[..4].copy_from_slice(&size.to_be_bytes());
    Ok(frame)
}

fn connect(address: &str, deadline: Instant) -> io::Result<TcpStream> {
    let mut last_error = None;
    let endpoints = address.to_socket_addrs().map_err(|error| {
        if error.kind() == io::ErrorKind::InvalidInput {
            error
        } else {
            io::Error::new(io::ErrorKind::AddrNotAvailable, error)
        }
    })?;
    for endpoint in endpoints {
        match TcpStream::connect_timeout(&endpoint, time_left(deadline)?) {
            Ok(stream) => {
                stream.set_nodelay(true)?;
                return Ok(stream);
            }
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| invalid("no upstream socket address")))
}

fn exchange<T: Decodable>(
    stream: &mut Connection,
    request: &[u8],
    api: ApiKey,
    version: i16,
    correlation: i32,
    deadline: Instant,
) -> io::Result<T> {
    stream.set_deadline(deadline);
    stream.write_all(request)?;
    stream.flush()?;
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = i32::from_be_bytes(size) as usize;
    let limit = if matches!(
        api,
        ApiKey::ApiVersions | ApiKey::SaslAuthenticate | ApiKey::SaslHandshake
    ) {
        64 * 1024
    } else {
        MAX_FRAME
    };
    if !(4..=limit).contains(&size) {
        return Err(invalid("invalid upstream Kafka response frame length"));
    }
    let mut frame = vec![0; size];
    stream.read_exact(&mut frame)?;
    let mut frame = Bytes::from(frame);
    let header = ResponseHeader::decode(&mut frame, api.response_header_version(version))
        .map_err(invalid)?;
    if header.correlation_id != correlation {
        return Err(invalid(
            "upstream Kafka response has the wrong correlation ID",
        ));
    }
    let response = T::decode(&mut frame, version).map_err(invalid)?;
    if frame.has_remaining() {
        return Err(invalid("trailing bytes in upstream Kafka response"));
    }
    Ok(response)
}

fn time_left(deadline: Instant) -> io::Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "upstream Kafka request timed out",
        ));
    }
    Ok(remaining)
}

fn check_error(operation: &str, code: i16) -> io::Result<()> {
    if let Some(error) = ResponseError::try_from_code(code) {
        let kind = match error {
            ResponseError::TopicAuthorizationFailed
            | ResponseError::ClusterAuthorizationFailed
            | ResponseError::GroupAuthorizationFailed
            | ResponseError::SaslAuthenticationFailed => io::ErrorKind::PermissionDenied,
            ResponseError::CorruptMessage => io::ErrorKind::InvalidData,
            ResponseError::BrokerNotAvailable => io::ErrorKind::WouldBlock,
            _ if error.is_retriable() => io::ErrorKind::WouldBlock,
            _ => io::ErrorKind::InvalidData,
        };
        return Err(io::Error::new(
            kind,
            format!("upstream {operation} failed ({code}): {error}"),
        ));
    }
    Ok(())
}

fn honor_throttle(throttle_ms: i32) {
    if throttle_ms > 0 {
        std::thread::sleep(Duration::from_millis(throttle_ms as u64));
    }
}

fn retry(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::WouldBlock, message)
}

pub(super) fn retryable(error: &io::Error) -> bool {
    stale_connection(error.kind())
        || matches!(
            error.kind(),
            io::ErrorKind::ConnectionRefused
                | io::ErrorKind::HostUnreachable
                | io::ErrorKind::NetworkDown
                | io::ErrorKind::NetworkUnreachable
                | io::ErrorKind::Interrupted
                | io::ErrorKind::AddrNotAvailable
        )
}

fn invalid(message: impl Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw_batch(base: i64, size: usize, attributes: u16) -> Vec<u8> {
        let mut bytes = vec![0; size];
        bytes[..8].copy_from_slice(&base.to_be_bytes());
        bytes[8..12].copy_from_slice(&((size - batch::PREFIX) as i32).to_be_bytes());
        bytes[16] = 2;
        bytes[21..23].copy_from_slice(&attributes.to_be_bytes());
        bytes[57..61].copy_from_slice(&1i32.to_be_bytes());
        bytes
    }

    #[test]
    fn kafka_fetch_cap_keeps_complete_batch_prefix() {
        for trailing in [5, 56] {
            let size = FETCH_BYTES as usize - trailing;
            let mut records = raw_batch(40, size, 0);
            records.extend_from_slice(&raw_batch(41, 61, 0)[..trailing]);
            let batches = split_batches(records.into(), 40, 42, false).unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].len(), size);
        }
    }

    #[test]
    fn partial_batch_is_retried_even_at_a_smaller_broker_limit() {
        let mut first = raw_batch(0, FETCH_BYTES as usize + 1, 0);
        first.truncate(FETCH_BYTES as usize);
        assert!(split_batches(first.into(), 0, 1, false).is_err());

        let mut small = raw_batch(0, 61, 0);
        small.extend_from_slice(&raw_batch(1, 61, 0)[..56]);
        let prefix = split_batches(small.into(), 0, 2, false).unwrap();
        assert_eq!(prefix.len(), 1);
        assert_eq!(prefix[0].len(), 61);
    }

    #[test]
    fn only_a_bootstrap_probe_accepts_a_batch_straddling_earliest() {
        let mut data = raw_batch(10, 61, 0);
        data[23..27].copy_from_slice(&3i32.to_be_bytes());
        data[57..61].copy_from_slice(&4i32.to_be_bytes());
        let bytes = Bytes::from(data);
        assert_eq!(split_batches(bytes.clone(), 12, 14, true).unwrap().len(), 1);
        assert!(split_batches(bytes.clone(), 12, 14, false).is_err());
        assert!(split_batches(bytes, 14, 15, true).is_err());
    }

    #[test]
    fn only_unavailable_offsets_can_refresh_the_committed_tail_probe() {
        use kafka_protocol::messages::fetch_response::EpochEndOffset;
        let mut source = Source {
            cluster_id: "test".into(),
            topic_id: Uuid::new_v4(),
            bootstrap: vec![],
            topic: TopicName(StrBytes::from_static_str("topic")),
            first_partition: 0,
            observed: vec![Some((0, 12))],
            wire: Wire::default(),
            partitions: vec![Leader {
                address: String::new(),
                epoch: 1,
            }],
        };
        let advanced = PartitionData::default()
            .with_partition_index(0)
            .with_log_start_offset(12)
            .with_high_watermark(12);
        let out_of_range = PartitionData::default()
            .with_partition_index(0)
            .with_error_code(ResponseError::OffsetOutOfRange.code());
        for (response, refresh) in [
            (out_of_range.clone(), true),
            (advanced.clone(), true),
            (
                advanced
                    .clone()
                    .with_error_code(ResponseError::TopicAuthorizationFailed.code()),
                false,
            ),
            (
                out_of_range.with_diverging_epoch(
                    EpochEndOffset::default().with_epoch(1).with_end_offset(8),
                ),
                false,
            ),
            (
                advanced
                    .clone()
                    .with_records(Some(Bytes::from_static(b"malformed"))),
                false,
            ),
            (advanced.with_log_start_offset(11), false), // the previously observed start was 12
        ] {
            let error = source.decode_partition(response, 10, false).unwrap_err();
            assert_eq!(
                error
                    .get_ref()
                    .is_some_and(|cause| cause.is::<UnavailableOffset>()),
                refresh,
                "{error}"
            );
            assert!(!retryable(&error)); // ordinary consumption never skips an unavailable offset
        }
    }

    #[test]
    fn source_errors_distinguish_refresh_from_terminal_failure() {
        for error in [
            ResponseError::FencedLeaderEpoch,
            ResponseError::NotLeaderOrFollower,
            ResponseError::RequestTimedOut,
            ResponseError::ThrottlingQuotaExceeded,
            ResponseError::UnknownTopicOrPartition,
        ] {
            assert!(retryable(&check_error("RPC", error.code()).unwrap_err()));
        }
        for error in [
            ResponseError::SaslAuthenticationFailed,
            ResponseError::TopicAuthorizationFailed,
            ResponseError::InvalidRequest,
            ResponseError::UnsupportedVersion,
        ] {
            assert!(!retryable(&check_error("RPC", error.code()).unwrap_err()));
        }
    }

    #[test]
    fn one_long_poll_contains_both_partitions_and_observes_a_throttle() {
        use kafka_protocol::messages::fetch_response::FetchableTopicResponse;
        use std::net::TcpListener;

        let topic_id = Uuid::new_v4();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut length = [0; 4];
            stream.read_exact(&mut length).unwrap();
            let mut frame = vec![0; u32::from_be_bytes(length) as usize];
            stream.read_exact(&mut frame).unwrap();
            let mut frame = Bytes::from(frame);
            let api = ApiKey::Fetch;
            let header =
                RequestHeader::decode(&mut frame, api.request_header_version(FETCH_VERSION))
                    .unwrap();
            let request = FetchRequest::decode(&mut frame, FETCH_VERSION).unwrap();
            assert_eq!(header.request_api_key, api as i16);
            assert_eq!((request.min_bytes, request.max_wait_ms), (1, 500));
            let partitions: Vec<_> = request.topics[0]
                .partitions
                .iter()
                .map(|p| p.partition)
                .collect();
            assert_eq!(partitions, [0, 1]);
            let response = FetchResponse::default()
                .with_throttle_time_ms(15)
                .with_responses(vec![
                    FetchableTopicResponse::default()
                        .with_topic_id(topic_id)
                        .with_partitions(
                            partitions
                                .into_iter()
                                .map(|p| {
                                    PartitionData::default()
                                        .with_partition_index(p)
                                        .with_log_start_offset(0)
                                        .with_high_watermark(0)
                                })
                                .collect(),
                        ),
                ]);
            let mut frame = BytesMut::new();
            ResponseHeader::default()
                .with_correlation_id(header.correlation_id)
                .encode(&mut frame, api.response_header_version(FETCH_VERSION))
                .unwrap();
            response.encode(&mut frame, FETCH_VERSION).unwrap();
            stream
                .write_all(&(frame.len() as i32).to_be_bytes())
                .unwrap();
            stream.write_all(&frame).unwrap();
        });
        let mut source = Source {
            cluster_id: "test".into(),
            topic_id,
            bootstrap: vec![address.clone()],
            topic: TopicName(StrBytes::from_static_str("topic")),
            first_partition: 0,
            observed: vec![None; 2],
            wire: Wire::default(),
            partitions: (0..2)
                .map(|_| Leader {
                    address: address.clone(),
                    epoch: 0,
                })
                .collect(),
        };
        let start = Instant::now();
        let result = source
            .fetch_many(&[(0, 0, None), (1, 0, None)], 500)
            .unwrap();
        assert_eq!(result, [(0, Vec::<Bytes>::new()), (1, Vec::new())]);
        assert!(start.elapsed() >= Duration::from_millis(15));
        server.join().unwrap();
    }

    #[test]
    fn gaps_and_transactional_batches_fail() {
        let gap = split_batches(raw_batch(1, 61, 0).into(), 0, 2, false).unwrap_err();
        assert_eq!(gap.kind(), io::ErrorKind::InvalidData);
        for attributes in [0x10, 0x20] {
            let unexpected =
                split_batches(raw_batch(0, 61, attributes).into(), 0, 1, false).unwrap_err();
            assert_eq!(unexpected.kind(), io::ErrorKind::Unsupported);
        }
    }
}
