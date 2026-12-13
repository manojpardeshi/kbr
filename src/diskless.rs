//! Payloads become visible only through a committed PostgreSQL manifest entry.
mod mirror;
pub(crate) use mirror::MirrorWriter;
mod packing;
mod pins;
pub(crate) use packing::{MAX_BATCHES, OBJECT_TARGET_BYTES, Pending, pack_linger};
pub(crate) mod catalog;

use crate::broker::{PartitionFetch, Topic};
use crate::storage::batch;
use bytes::Bytes;
use catalog::{BatchRef, Catalog, Stored};
use kafka_rust_core::blob::Blob;
use sha2::{Digest, Sha256};
use std::env;
use std::io;
use std::ops::Range;
use std::sync::Arc;

const STORAGE_ERROR: i16 = 56;
// One partition response may span many small objects even when it fits the
// Kafka byte limit. Bound both the Blob work and the SQL manifest scan.
const MAX_FETCH_RANGES: usize = 64;
const MAX_FETCH_BATCHES: usize = 512;

pub struct Diskless {
    blobs: Arc<Blob>,
    pub(crate) db: Arc<Catalog>,
    packer: packing::Packer,
    readers: Arc<pins::Pins>,
}

fn io_failure(e: io::Error) -> i16 {
    eprintln!("diskless object operation failed: {}", e.kind());
    STORAGE_ERROR
}

impl Diskless {
    pub fn open(branch: &str) -> io::Result<Self> {
        let url = env::var("KAFKA_POSTGRES_URL").map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "KAFKA_POSTGRES_URL is required",
            )
        })?;
        let blobs = Arc::new(Blob::open()?);
        let db = Arc::new(Catalog::open_branch(&url, &blobs.identity(), branch)?);
        #[cfg(feature = "diskless-crash-tests")]
        let pause = env::var("KAFKA_TEST_PAUSE_AT").ok();
        #[cfg(feature = "diskless-crash-tests")]
        if pause
            .as_deref()
            .is_some_and(|v| !matches!(v, "after-upload" | "after-commit"))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "unknown test pause boundary",
            ));
        }
        let readers = pins::Pins::new(&url)?;
        let packer = packing::Packer::open(
            db.clone(),
            blobs.clone(),
            readers.clone(),
            #[cfg(feature = "diskless-crash-tests")]
            pause,
        )?;
        Ok(Self {
            blobs,
            db,
            packer,
            readers,
        })
    }

    pub fn cluster_id(&self) -> &str {
        &self.db.cluster_id
    }

    pub fn topics(&self) -> Result<Vec<Topic>, i16> {
        self.db.topics()
    }

    pub fn create(&self, name: &str, partitions: i32, validate_only: bool) -> Result<Topic, i16> {
        self.db.create(name, partitions, validate_only)
    }

    pub fn init_producer(&self) -> Result<(i64, i16), i16> {
        self.db.init_producer()
    }

    pub fn submit(&self, requests: Vec<(String, i32, Bytes)>) -> Vec<Result<Pending, i16>> {
        let mut jobs = Vec::new();
        let replies = requests
            .into_iter()
            .map(|(name, partition, data)| {
                let (job, pending) = self.prepare(name, partition, data)?;
                jobs.push(job);
                Ok(pending)
            })
            .collect();
        self.packer.enqueue(jobs);
        replies
    }

    fn prepare(
        &self,
        name: String,
        partition: i32,
        data: Bytes,
    ) -> Result<(packing::Job, Pending), i16> {
        // Reject unknown partitions before uploading an object. Publication rechecks the head.
        self.db.check_writable(&name, partition)?;
        let summary = batch::validate(&data, |_, _| ()).map_err(|e| {
            if e.kind() == io::ErrorKind::Unsupported {
                76i16
            } else {
                2
            }
        })?;
        let batch = BatchRef {
            key: String::new(),
            object_offset: 0,
            max_timestamp: summary.max_timestamp,
            digest: Sha256::digest(&data).into(),
            size: i32::try_from(data.len()).map_err(|_| 10i16)?,
            count: summary.count,
            producer_id: i64::from_be_bytes(data[43..51].try_into().unwrap()),
            epoch: i16::from_be_bytes(data[51..53].try_into().unwrap()),
            sequence: i32::from_be_bytes(data[53..57].try_into().unwrap()),
        };
        Ok(packing::Packer::job(name, partition, batch, data))
    }

    fn read_batches(&self, items: &[Stored]) -> Result<(Vec<u8>, bool), i16> {
        let ranges = batch_ranges(items, |key, start, size| {
            self.blobs.cached_range(key, start, size).is_some()
        })?;
        // A fetch ending exactly at the last visible batch can still wait for
        // min_bytes. End the long poll early only when the plan omitted data.
        let at_limit = ranges.len() == MAX_FETCH_RANGES
            && ranges
                .iter()
                .map(|range| range.batches.len())
                .sum::<usize>()
                < items.len();
        let mut records = Vec::new();
        self.blobs
            .visit_ranges(
                ranges
                    .into_iter()
                    .map(|range| (range.batches[0].key.as_str(), range.bytes, range.batches)),
                |items, bytes| append_batches(&mut records, items, &bytes),
            )
            .map_err(io_failure)?;
        Ok((records, at_limit))
    }

    pub fn fetch(
        &self,
        name: &str,
        p: i32,
        offset: i64,
        max_bytes: usize,
    ) -> Result<PartitionFetch, i16> {
        let _reader = self.readers.pin().map_err(io_failure)?;
        let page = self.db.visible_refs(name, p, offset, max_bytes)?;
        let (records, range_limit) = self.read_batches(&page.batches)?;
        Ok(PartitionFetch {
            start: page.start,
            end: page.end,
            records,
            at_limit: page.at_limit || range_limit,
        })
    }

    pub fn end_offset(&self, name: &str, p: i32) -> Result<i64, i16> {
        self.db.end(name, p)
    }

    pub fn offset_at(&self, name: &str, p: i32, timestamp: i64) -> Result<(i64, i64), i16> {
        let _reader = self.readers.pin().map_err(io_failure)?;
        let end = self.end_offset(name, p)?;
        let mut from = 0;
        while let Some(candidate) = self.db.timestamp_candidate(name, p, from, end, timestamp)? {
            let base = candidate.stored.base;
            let (bytes, _) = self.read_batches(std::slice::from_ref(&candidate.stored))?;
            let mut found = None;
            let summary = batch::validate(&bytes, |delta, ts| {
                if ts >= timestamp && found.is_none() {
                    found = Some((ts, delta));
                }
            })
            .map_err(|_| STORAGE_ERROR)?;
            if summary.count != candidate.count
                || candidate
                    .max_timestamp
                    .is_some_and(|max| max != summary.max_timestamp)
            {
                return Err(STORAGE_ERROR);
            }
            if candidate.max_timestamp.is_none() {
                self.db
                    .backfill_timestamp(&candidate, summary.max_timestamp)?;
            }
            if let Some((ts, delta)) = found {
                return Ok((ts, base.checked_add(i64::from(delta)).ok_or(STORAGE_ERROR)?));
            }
            from = base
                .checked_add(i64::from(candidate.count))
                .ok_or(STORAGE_ERROR)?;
        }
        Ok((-1, -1))
    }
}

struct BatchRange<'a> {
    batches: &'a [Stored],
    bytes: Range<u64>,
}

// Group only physically adjacent, uncached manifest ranges. Offsets and digests
// remain per-batch, including when one GET covers several logical Kafka offsets.
fn batch_ranges(
    mut items: &[Stored],
    cached: impl Fn(&str, u64, u64) -> bool,
) -> Result<Vec<BatchRange<'_>>, i16> {
    let mut ranges = Vec::new();
    while let Some(first) = items.first() {
        let start = u64::try_from(first.object_offset).map_err(|_| STORAGE_ERROR)?;
        let size = u64::try_from(first.size).map_err(|_| STORAGE_ERROR)?;
        let mut end = start.checked_add(size).ok_or(STORAGE_ERROR)?;
        let mut count = 1;
        if !cached(&first.key, start, size) {
            for next in &items[1..] {
                if next.key != first.key || u64::try_from(next.object_offset) != Ok(end) {
                    break;
                }
                let size = u64::try_from(next.size).map_err(|_| STORAGE_ERROR)?;
                if cached(&first.key, end, size) {
                    break;
                }
                end = end.checked_add(size).ok_or(STORAGE_ERROR)?;
                count += 1;
            }
        }
        ranges.push(BatchRange {
            batches: &items[..count],
            bytes: start..end,
        });
        if ranges.len() == MAX_FETCH_RANGES {
            break;
        }
        items = &items[count..];
    }
    Ok(ranges)
}

fn append_batches(records: &mut Vec<u8>, items: &[Stored], mut bytes: &[u8]) -> io::Result<()> {
    let corrupt = || io::Error::new(io::ErrorKind::InvalidData, "invalid stored batch");
    for item in items {
        let (batch, rest) = bytes
            .split_at_checked(item.size as usize)
            .ok_or_else(corrupt)?;
        if batch.len() < 61 || Sha256::digest(batch)[..] != item.digest {
            return Err(corrupt());
        }
        let at = records.len();
        records.extend_from_slice(batch);
        records[at..at + 8].copy_from_slice(&item.base.to_be_bytes());
        records[at + 12..at + 16].copy_from_slice(&0i32.to_be_bytes());
        bytes = rest;
    }
    if !bytes.is_empty() {
        return Err(corrupt());
    }
    Ok(())
}

#[cfg(test)]
mod object_tests;
