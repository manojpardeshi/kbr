use r2d2::{ManageConnection, Pool, PooledConnection};
use std::collections::BTreeMap;
use std::io;

use kafka_protocol::error::ResponseError;
use kafka_rust_core::branch::ROOT;
use kafka_rust_core::catalog_db::{
    Config, config, connect, database_error, prepare_schema, recover_root_history, seal_roots,
};
use postgres::{Client, GenericClient};
use uuid::Uuid;

use crate::broker::{MAX_PARTITIONS, Topic, valid_name};

#[path = "mirror_catalog.rs"]
mod mirror_catalog;
#[path = "publication.rs"]
mod publication;

const STORAGE_ERROR: i16 = ResponseError::KafkaStorageError.code();
const UNKNOWN_PARTITION: i16 = ResponseError::UnknownTopicOrPartition.code();
const SEQUENCE_ERROR: i16 = ResponseError::OutOfOrderSequenceNumber.code();
const CLUSTER_ROW: &str =
    "SELECT version, cluster_id, store_identity FROM kafka_diskless.cluster WHERE singleton";

pub struct BatchRef {
    pub key: String,
    pub object_offset: i64,
    pub digest: [u8; 32],
    pub size: i32,
    pub count: i32,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub epoch: i16,
    pub sequence: i32,
}

pub struct Stored {
    pub base: i64,
    pub key: String,
    pub object_offset: i64,
    pub digest: [u8; 32],
    pub size: i32,
}

pub(super) struct ManifestPage {
    pub start: i64,
    pub end: i64,
    pub batches: Vec<Stored>,
    pub at_limit: bool,
}

pub(super) struct TimestampCandidate {
    pub stored: Stored,
    pub count: i32,
    pub max_timestamp: Option<i64>,
    table: &'static str,
    partition: Uuid,
}

const ROOT_BATCHES: &str = "kafka_diskless.batches";
const CHILD_BATCHES: &str = "kafka_diskless.branch_batches";

#[derive(PartialEq, Eq)]
struct Child {
    name: String,
    cluster_id: Uuid,
    topics: BTreeMap<String, ChildTopic>,
}

#[derive(PartialEq, Eq)]
struct ChildTopic {
    id: Uuid,
    partitions: Vec<ChildPartition>,
}

#[derive(PartialEq, Eq)]
struct ChildPartition {
    id: Uuid,
    parent_id: Uuid,
    fork_offset: i64,
}

impl Child {
    fn load(client: &mut impl GenericClient, name: &str) -> io::Result<Self> {
        let rows = client
            .query(
                "SELECT b.cluster_id, bt.topic_id, t.name, p.partition_index,
                        p.id, p.parent_partition_id, p.fork_offset
                 FROM kafka_diskless.branches b
                 JOIN kafka_diskless.branch_topics bt ON bt.cluster_id = b.cluster_id
                 JOIN kafka_diskless.topics t ON t.id = bt.parent_topic_id
                 JOIN kafka_diskless.branch_partitions p ON p.topic_id = bt.topic_id
                 WHERE b.name = $1 ORDER BY t.name, p.partition_index",
                &[&name],
            )
            .map_err(database_error)?;
        let cluster_id = rows
            .first()
            .map(|row| row.get(0))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown diskless branch"))?;
        let mut topics = BTreeMap::new();
        for row in rows {
            let topic = topics.entry(row.get(2)).or_insert_with(|| ChildTopic {
                id: row.get(1),
                partitions: Vec::new(),
            });
            if row.get::<_, i32>(3) != topic.partitions.len() as i32 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "incomplete branch partition list",
                ));
            }
            topic.partitions.push(ChildPartition {
                id: row.get(4),
                parent_id: row.get(5),
                fork_offset: row.get(6),
            });
        }
        Ok(Self {
            name: name.to_owned(),
            cluster_id,
            topics,
        })
    }
}

struct Head<'a> {
    id: Uuid,
    start: i64,
    end: i64,
    source_topic: Option<Uuid>,
    child_partition: Option<&'a ChildPartition>,
}

impl Head<'_> {
    fn ensure_writable(&self) -> Result<(), i16> {
        if self.source_topic.is_some() {
            return Err(ResponseError::PolicyViolation.code());
        }
        Ok(())
    }

    // Each child partition has its own immutable parent prefix and local suffix.
    fn source_at(&self, offset: i64) -> (&'static str, Uuid, i64) {
        match self.child_partition {
            Some(p) if offset < p.fork_offset => (ROOT_BATCHES, p.parent_id, p.fork_offset),
            Some(_) => (CHILD_BATCHES, self.id, self.end),
            None => (ROOT_BATCHES, self.id, self.end),
        }
    }
}

pub struct Catalog {
    pub cluster_id: String,
    child: Option<Child>,
    pub(crate) config: Config,
    pool: Pool<Manager>,
}
pub(crate) struct Manager {
    config: Config,
    root_id: String,
    store_identity: String,
}
impl ManageConnection for Manager {
    type Connection = Client;
    type Error = io::Error;
    fn connect(&self) -> io::Result<Client> {
        let mut c = connect(&self.config)?;
        let row = c.query_one(CLUSTER_ROW, &[]).map_err(database_error)?;
        if cluster_id(row, &self.store_identity)? != self.root_id {
            return Err(io::Error::other("catalog identity changed"));
        }
        Ok(c)
    }
    fn is_valid(&self, c: &mut Client) -> io::Result<()> {
        c.simple_query("SELECT 1")
            .map_err(database_error)
            .map(|_| ())
    }
    fn has_broken(&self, c: &mut Client) -> bool {
        c.is_closed()
    }
}

fn storage_error(err: postgres::Error) -> i16 {
    eprintln!("{}", database_error(err));
    STORAGE_ERROR
}

// Publication is already durable when this runs. Preserve its acknowledgement
// if timestamp sealing loses its connection; the pending xid is recoverable.
fn seal_committed_roots(client: &mut Client, partitions: &[Uuid]) {
    if let Err(err) = seal_roots(client, partitions) {
        eprintln!(
            "diskless checkpoint sealing deferred: {}",
            database_error(err)
        );
    }
}

fn cluster_id(row: postgres::Row, store_identity: &str) -> io::Result<String> {
    if row.get::<_, i16>(0) != 1 {
        return Err(io::Error::other("unsupported diskless catalog version"));
    }
    if row.get::<_, &str>(2) != store_identity {
        return Err(io::Error::other(
            "diskless catalog uses a different object store",
        ));
    }
    Ok(row.get::<_, Uuid>(1).to_string())
}

impl Catalog {
    pub(crate) fn is_child(&self) -> bool {
        self.child.is_some()
    }

    #[cfg(test)]
    pub fn open(url: &str, store_identity: &str) -> io::Result<Self> {
        Self::open_branch(url, store_identity, ROOT)
    }

    pub fn open_branch(url: &str, store_identity: &str, branch: &str) -> io::Result<Self> {
        let config = config(url)?;
        let mut client = connect(&config)?;
        let mut tx = client.transaction().map_err(database_error)?;
        prepare_schema(&mut tx)?;
        tx.execute(
            "INSERT INTO kafka_diskless.cluster (singleton, version, cluster_id, store_identity)
             VALUES (true, 1, $1, $2) ON CONFLICT (singleton) DO NOTHING",
            &[&Uuid::new_v4(), &store_identity],
        )
        .map_err(database_error)?;
        let root_id = cluster_id(
            tx.query_one(CLUSTER_ROW, &[]).map_err(database_error)?,
            store_identity,
        )?;
        let child = if branch == ROOT {
            None
        } else {
            Some(Child::load(&mut tx, branch)?)
        };
        tx.commit().map_err(database_error)?;
        recover_root_history(&mut client)?;
        Ok(Self {
            cluster_id: child
                .as_ref()
                .map_or_else(|| root_id.clone(), |b| b.cluster_id.to_string()),
            child,
            pool: Pool::builder()
                .max_size(6)
                .min_idle(Some(0))
                .test_on_check_out(false)
                .connection_timeout(std::time::Duration::from_secs(5))
                .build_unchecked(Manager {
                    config: config.clone(),
                    root_id,
                    store_identity: store_identity.to_owned(),
                }),
            config,
        })
    }

    pub(crate) fn connection(&self) -> Result<PooledConnection<Manager>, i16> {
        // The server can close an idle pooled connection after it was returned.
        // Retry only this read-only generation check, before giving out the lease.
        for _ in 0..2 {
            let mut c = self.pool.get().map_err(|_| STORAGE_ERROR)?;
            if c.is_closed() {
                continue;
            }
            if let Some(child) = &self.child {
                match c.query_opt(
                    "SELECT 1 FROM kafka_diskless.branches WHERE name=$1 AND cluster_id=$2",
                    &[&child.name, &child.cluster_id],
                ) {
                    Ok(Some(_)) => {}
                    Ok(None) => return Err(UNKNOWN_PARTITION),
                    Err(_) if c.is_closed() => continue,
                    Err(e) => return Err(storage_error(e)),
                }
            }
            return Ok(c);
        }
        Err(STORAGE_ERROR)
    }

    pub(crate) fn activity(&self) -> io::Result<kafka_rust_core::catalog_db::CatalogActivity> {
        // These counters belong to the catalog even if this listener's branch was deleted.
        let mut client = self
            .pool
            .get()
            .map_err(|_| io::Error::other("catalog unavailable"))?;
        let row = client
            .query_one(
                "SELECT forks,branch_deletes,gc_runs,gc_objects FROM kafka_diskless.catalog_activity WHERE singleton",
                &[],
            )
            .map_err(database_error)?;
        Ok(kafka_rust_core::catalog_db::CatalogActivity {
            forks: row.get(0),
            branch_deletes: row.get(1),
            gc_runs: row.get(2),
            gc_objects: row.get(3),
        })
    }

    pub fn topics(&self) -> Result<Vec<Topic>, i16> {
        if let Some(child) = &self.child {
            drop(self.connection()?);
            return Ok(child
                .topics
                .iter()
                .map(|(name, topic)| Topic {
                    name: name.clone(),
                    id: topic.id,
                    partitions: topic.partitions.len() as i32,
                })
                .collect());
        }
        Ok(self
            .connection()?
            .query(
                "SELECT t.name, t.id, count(*)::integer FROM kafka_diskless.topics t
                 JOIN kafka_diskless.root_partitions p ON p.topic_id = t.id
                 GROUP BY t.id ORDER BY t.name",
                &[],
            )
            .map_err(storage_error)?
            .into_iter()
            .map(|row| Topic {
                name: row.get(0),
                id: row.get(1),
                partitions: row.get(2),
            })
            .collect())
    }

    pub fn create(&self, name: &str, partitions: i32, validate_only: bool) -> Result<Topic, i16> {
        if !valid_name(name) {
            return Err(ResponseError::InvalidTopicException.code());
        }
        let partitions = if partitions == -1 { 1 } else { partitions };
        if !(1..=MAX_PARTITIONS).contains(&partitions) {
            return Err(ResponseError::InvalidPartitions.code());
        }
        if let Some(child) = &self.child {
            drop(self.connection()?);
            return Err(if child.topics.contains_key(name) {
                ResponseError::TopicAlreadyExists.code()
            } else {
                ResponseError::PolicyViolation.code()
            });
        }
        let topic = Topic {
            name: name.to_owned(),
            id: Uuid::new_v4(),
            partitions,
        };
        let mut client = self.connection()?;
        if validate_only {
            let exists = client
                .query_opt(
                    "SELECT 1 FROM kafka_diskless.topics WHERE name = $1",
                    &[&name],
                )
                .map_err(storage_error)?;
            return if exists.is_some() {
                Err(ResponseError::TopicAlreadyExists.code())
            } else {
                Ok(topic)
            };
        }
        let mut tx = client.transaction().map_err(storage_error)?;
        let created = tx
            .execute(
                "INSERT INTO kafka_diskless.topics (id, name) VALUES ($1, $2)
                 ON CONFLICT (name) DO NOTHING",
                &[&topic.id, &name],
            )
            .map_err(storage_error)?;
        if created == 0 {
            return Err(ResponseError::TopicAlreadyExists.code());
        }
        let ids: Vec<_> = (0..partitions).map(|_| Uuid::new_v4()).collect();
        tx.execute(
            "INSERT INTO kafka_diskless.root_partitions (id, topic_id, partition_index)
             SELECT id, $1, (ordinality - 1)::integer
             FROM unnest($2::uuid[]) WITH ORDINALITY AS p(id, ordinality)",
            &[&topic.id, &ids],
        )
        .map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        seal_committed_roots(&mut client, &ids);
        Ok(topic)
    }

    pub fn init_producer(&self) -> Result<(i64, i16), i16> {
        let mut client = self.connection()?;
        let row = if let Some(child) = &self.child {
            client.query_one(
                "INSERT INTO kafka_diskless.branch_producers (cluster_id)
                 VALUES ($1) RETURNING id, epoch",
                &[&child.cluster_id],
            )
        } else {
            client.query_one(
                "INSERT INTO kafka_diskless.producers DEFAULT VALUES RETURNING id, epoch",
                &[],
            )
        };
        let row = row.map_err(storage_error)?;
        Ok((row.get(0), row.get(1)))
    }

    fn head(
        &self,
        client: &mut impl GenericClient,
        name: &str,
        partition: i32,
        lock: bool,
    ) -> Result<Head<'_>, i16> {
        let suffix = if lock { " FOR UPDATE OF p" } else { "" };
        let (row, child_partition) = if let Some(child) = &self.child {
            let p = child
                .topics
                .get(name)
                .and_then(|topic| topic.partitions.get(partition as usize))
                .ok_or(UNKNOWN_PARTITION)?;
            let row = client.query_opt(
                &format!(
                    "SELECT p.id, p.next_offset,p.start_offset,NULL::uuid FROM kafka_diskless.branch_partitions p
                     WHERE p.id = $1{suffix}"
                ),
                &[&p.id],
            );
            (row, Some(p))
        } else {
            let row = client.query_opt(
                &format!(
                    "SELECT p.id, p.next_offset,p.start_offset,t.source_topic_id FROM kafka_diskless.root_partitions p
                     JOIN kafka_diskless.topics t ON t.id = p.topic_id
                     WHERE t.name = $1 AND p.partition_index = $2{suffix}"
                ),
                &[&name, &partition],
            );
            (row, None)
        };
        let row = row.map_err(storage_error)?.ok_or(UNKNOWN_PARTITION)?;
        Ok(Head {
            id: row.get(0),
            end: row.get(1),
            start: row.get(2),
            source_topic: row.get(3),
            child_partition,
        })
    }

    fn batch_table(&self) -> &'static str {
        if self.child.is_some() {
            CHILD_BATCHES
        } else {
            ROOT_BATCHES
        }
    }

    #[cfg(test)]
    pub fn publish(&self, name: &str, partition: i32, batch: &BatchRef) -> Result<i64, i16> {
        self.publish_group(&[(name, partition, batch)])?[0]
    }

    pub fn end(&self, name: &str, partition: i32) -> Result<i64, i16> {
        let _timer = kafka_rust_core::metrics::Operation::PgEndOffset.start();
        Ok(self
            .head(&mut *self.connection()?, name, partition, false)?
            .end)
    }

    pub(super) fn check_writable(&self, name: &str, partition: i32) -> Result<(), i16> {
        self.head(&mut *self.connection()?, name, partition, false)?
            .ensure_writable()
    }

    pub(super) fn timestamp_candidate(
        &self,
        name: &str,
        partition: i32,
        from: i64,
        end: i64,
        timestamp: i64,
    ) -> Result<Option<TimestampCandidate>, i16> {
        let mut client = self.connection()?;
        let head = self.head(&mut *client, name, partition, false)?;
        let mut lower = from.max(head.start);
        let end = end.min(head.end);
        while lower < end {
            let (table, source, upper) = head.source_at(lower);
            let upper = upper.min(end);
            // Offset order matters even when the producer's clock moves backwards.
            // An unknown legacy maximum is a candidate until the verified payload
            // supplies it. Never skip such a batch in favor of a later known hit.
            let row = client
                .query_opt(
                    &format!(
                        "SELECT base_offset, record_count, object_key, digest, size_bytes,
                                 object_offset, max_timestamp FROM {table}
                          WHERE partition_id = $1 AND base_offset >= $2 AND base_offset < $3
                          AND (max_timestamp >= $4 OR max_timestamp IS NULL)
                          ORDER BY base_offset LIMIT 1"
                    ),
                    &[&source, &lower, &upper, &timestamp],
                )
                .map_err(storage_error)?;
            if let Some(row) = row {
                return Ok(Some(TimestampCandidate {
                    stored: Stored {
                        base: row.get(0),
                        key: row.get(2),
                        digest: row
                            .get::<_, &[u8]>(3)
                            .try_into()
                            .map_err(|_| STORAGE_ERROR)?,
                        size: row.get(4),
                        object_offset: row.get(5),
                    },
                    count: row.get(1),
                    max_timestamp: row.get(6),
                    table,
                    partition: source,
                }));
            }
            lower = upper;
        }
        Ok(None)
    }

    pub(super) fn backfill_timestamp(
        &self,
        candidate: &TimestampCandidate,
        max_timestamp: i64,
    ) -> Result<(), i16> {
        self.connection()?
            .execute(
                &format!(
                    "UPDATE {} SET max_timestamp = $3 WHERE partition_id = $1
                      AND base_offset = $2 AND digest = $4 AND max_timestamp IS NULL",
                    candidate.table
                ),
                &[
                    &candidate.partition,
                    &candidate.stored.base,
                    &max_timestamp,
                    &&candidate.stored.digest[..],
                ],
            )
            .map_err(storage_error)?;
        Ok(())
    }

    pub fn start_offset(&self, name: &str, partition: i32) -> Result<i64, i16> {
        Ok(self
            .head(&mut *self.connection()?, name, partition, false)?
            .start)
    }

    #[cfg(test)]
    pub fn refs(
        &self,
        name: &str,
        partition: i32,
        from: i64,
        max_bytes: usize,
    ) -> Result<(i64, Vec<Stored>), i16> {
        self.visible_refs(name, partition, from, max_bytes)
            .map(|page| (page.end, page.batches))
    }

    pub(super) fn visible_refs(
        &self,
        name: &str,
        partition: i32,
        from: i64,
        max_bytes: usize,
    ) -> Result<ManifestPage, i16> {
        let _timer = kafka_rust_core::metrics::Operation::PgFetchRefs.start();
        let mut client = self.connection()?;
        let head = self.head(&mut *client, name, partition, false)?;
        let end = head.end;
        if !(head.start..=end).contains(&from) {
            return Err(ResponseError::OffsetOutOfRange.code());
        }
        let mut page = ManifestPage {
            start: head.start,
            end,
            batches: Vec::new(),
            at_limit: false,
        };
        if from == end || max_bytes == 0 {
            return Ok(page);
        }
        // References never change. Pin the visible end before paging to exclude later commits.
        let (table, source, _) = head.source_at(from);
        let mut base: i64 = client
            .query_opt(
                &format!(
                    "SELECT base_offset FROM {table}
                     WHERE partition_id = $1 AND base_offset <= $2 ORDER BY base_offset DESC LIMIT 1"
                ),
                &[&source, &from],
            )
            .map_err(storage_error)?
            .ok_or(STORAGE_ERROR)?
            .get(0);
        let mut remaining = max_bytes;
        while base < end && remaining > 0 && page.batches.len() < super::MAX_FETCH_BATCHES {
            let rows_to_read = (super::MAX_FETCH_BATCHES - page.batches.len()).min(64) as i64;
            let (table, source, limit) = head.source_at(base);
            let rows = client
                .query(
                    &format!(
                        "SELECT base_offset, record_count, object_key, digest, size_bytes, object_offset
                         FROM {table} WHERE partition_id = $1 AND base_offset >= $2
                         AND base_offset < $3 ORDER BY base_offset LIMIT $4"
                    ),
                    &[&source, &base, &limit, &rows_to_read],
                )
                .map_err(storage_error)?;
            if rows.is_empty() {
                return Err(STORAGE_ERROR);
            }
            for row in rows {
                let size: i32 = row.get(4);
                if row.get::<_, i64>(0) != base {
                    return Err(STORAGE_ERROR);
                }
                if !page.batches.is_empty() && size as usize > remaining {
                    page.at_limit = true;
                    return Ok(page);
                }
                page.batches.push(Stored {
                    base,
                    key: row.get(2),
                    object_offset: row.get(5),
                    digest: row
                        .get::<_, &[u8]>(3)
                        .try_into()
                        .map_err(|_| STORAGE_ERROR)?,
                    size,
                });
                remaining = remaining.saturating_sub(size as usize);
                base = base
                    .checked_add(i64::from(row.get::<_, i32>(1)))
                    .filter(|next| *next <= limit)
                    .ok_or(STORAGE_ERROR)?;
            }
        }
        page.at_limit = base < end;
        Ok(page)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_rust_core::branch::{create_branch, create_branch_at, create_branch_partitions};
    use postgres::Transaction;
    use std::sync::Barrier;
    use std::thread;
    use std::time::{Duration, SystemTime};

    fn partition_id(db: &Catalog, topic: Uuid, partition: i32) -> Uuid {
        let table = if db.child.is_some() {
            "branch_partitions"
        } else {
            "root_partitions"
        };
        db.connection()
            .unwrap()
            .query_one(
                &format!(
                    "SELECT id FROM kafka_diskless.{table}
                          WHERE topic_id = $1 AND partition_index = $2"
                ),
                &[&topic, &partition],
            )
            .unwrap()
            .get(0)
    }

    fn batch(producer_id: i64, sequence: i32, count: i32, digest: u8) -> BatchRef {
        BatchRef {
            key: Uuid::new_v4().to_string(),
            object_offset: 0,
            max_timestamp: i64::from(digest),
            digest: [digest; 32],
            size: 100,
            count,
            producer_id,
            epoch: 0,
            sequence,
        }
    }

    #[test]
    #[ignore = "requires disposable PostgreSQL"]
    fn timestamp_candidates_respect_offset_order_branch_cuts_and_legacy_rows() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let root = Catalog::open(&url, "catalog-integration-test").unwrap();
        let name = Uuid::new_v4().to_string();
        let topic = root.create(&name, 1, false).unwrap();
        let id = partition_id(&root, topic.id, 0);
        let append = |catalog: &Catalog, max_timestamp| {
            let mut item = batch(-1, -1, 3, 9);
            item.epoch = -1;
            item.max_timestamp = max_timestamp;
            catalog.publish(&name, 0, &item).unwrap()
        };
        let branch = Uuid::new_v4().to_string();
        assert_eq!(append(&root, 30), 0);
        assert_eq!(append(&root, 20), 3);
        create_branch(&url, &branch, ROOT, &name).unwrap();
        let child = Catalog::open_branch(&url, "catalog-integration-test", &branch).unwrap();
        assert_eq!(append(&root, 100), 6);
        assert_eq!(append(&child, 60), 6);
        let candidate = |catalog: &Catalog, from, ts| {
            catalog
                .timestamp_candidate(&name, 0, from, catalog.end(&name, 0).unwrap(), ts)
                .unwrap()
        };
        assert_eq!(candidate(&root, 0, 20).unwrap().stored.base, 0);
        assert_eq!(candidate(&child, 0, 50).unwrap().stored.base, 6);
        assert!(candidate(&child, 0, 61).is_none());
        assert_eq!(candidate(&root, 0, 61).unwrap().stored.base, 6);
        root.connection()
            .unwrap()
            .execute(
                "UPDATE kafka_diskless.batches SET max_timestamp = NULL
             WHERE partition_id = $1 AND base_offset = 3",
                &[&id],
            )
            .unwrap();
        let legacy = candidate(&child, 0, 50).unwrap();
        assert_eq!((legacy.stored.base, legacy.max_timestamp), (3, None));
        child.backfill_timestamp(&legacy, 20).unwrap();
        // Concurrent backfills of the same immutable payload are idempotent.
        child.backfill_timestamp(&legacy, 20).unwrap();
        assert_eq!(candidate(&child, 0, 50).unwrap().stored.base, 6);
        assert_eq!(candidate(&root, 0, 50).unwrap().stored.base, 6);
        assert!(candidate(&child, 0, 61).is_none());
    }

    #[test]
    #[ignore = "requires disposable PostgreSQL"]
    fn fetch_manifest_limit_spans_the_parent_prefix_and_branch_suffix() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let root = Catalog::open(&url, store).unwrap();
        let name = Uuid::new_v4().to_string();
        root.create(&name, 1, false).unwrap();
        let publish = |catalog: &Catalog, batches: usize, digest| {
            let mut item = batch(-1, -1, 2, digest);
            item.epoch = -1;
            let requests = vec![(name.as_str(), 0, &item); batches];
            assert!(
                catalog
                    .publish_group(&requests)
                    .unwrap()
                    .iter()
                    .all(Result::is_ok)
            );
        };
        // The first page crosses the fork and spans multiple SQL queries on each side.
        let prefix = 71;
        publish(&root, prefix, 1);
        let branch = Uuid::new_v4().to_string();
        create_branch(&url, &branch, ROOT, &name).unwrap();
        let child = Catalog::open_branch(&url, store, &branch).unwrap();
        let cap = super::super::MAX_FETCH_BATCHES;
        let total = cap + 5;
        publish(&root, 1, 2);
        publish(&child, total - prefix, 3);
        let page = child.visible_refs(&name, 0, 1, usize::MAX).unwrap();
        assert_eq!((page.start, page.end), (0, 2 * total as i64));
        assert_eq!(page.batches.len(), cap);
        assert!(page.at_limit);
        for (i, item) in page.batches.iter().enumerate() {
            assert_eq!(item.base, 2 * i as i64);
            assert_eq!(item.digest[0], if i < prefix { 1 } else { 3 });
        }
        let rest = child
            .visible_refs(&name, 0, 2 * cap as i64, usize::MAX)
            .unwrap();
        assert_eq!(rest.batches.len(), total - cap);
        assert_eq!(rest.batches[0].base, 2 * cap as i64);
        assert_eq!(rest.end, page.end);
        assert!(!rest.at_limit);
        let exact = child
            .visible_refs(&name, 0, 2 * (total - cap) as i64, usize::MAX)
            .unwrap();
        assert_eq!(exact.batches.len(), cap);
        assert!(!exact.at_limit);
        let oversized = child.visible_refs(&name, 0, 1, 1).unwrap();
        assert_eq!(oversized.batches.len(), 1);
        assert_eq!(oversized.batches[0].base, 0);
        assert!(oversized.at_limit);
    }

    #[test]
    #[ignore = "requires disposable PostgreSQL with track_commit_timestamp=on"]
    fn historical_fork_uses_commit_time_even_when_writer_was_already_publishing() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let root = Catalog::open(&url, "catalog-integration-test").unwrap();
        let name = Uuid::new_v4().to_string();
        let topic = root.create(&name, 1, false).unwrap();
        let log_id = partition_id(&root, topic.id, 0);
        let mut observer = connect(&config(&url).unwrap()).unwrap();
        let created: SystemTime = observer.query_one(
            "SELECT committed_at FROM kafka_diskless.root_checkpoints WHERE partition_id = $1 AND end_offset = 0",
            &[&log_id],
        ).unwrap().get(0);
        let at = |time| create_branch_at(&url, &Uuid::new_v4().to_string(), ROOT, &name, time);
        assert_eq!(
            at(created - Duration::from_nanos(1)).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(at(created).unwrap().fork_offset, 0);
        assert_eq!(
            at(created + Duration::from_secs(86_400))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        let (pid, _) = root.init_producer().unwrap();
        let batch = batch(pid, 0, 3, 70);
        assert_eq!(root.publish(&name, 0, &batch), Ok(0));
        assert_eq!(root.publish(&name, 0, &batch), Ok(0));
        let first_commit: SystemTime = observer.query_one(
            "SELECT pg_xact_commit_timestamp(xmin) FROM kafka_diskless.batches WHERE partition_id = $1",
            &[&log_id],
        ).unwrap().get(0);
        assert_eq!(at(first_commit).unwrap().fork_offset, 3);

        // Stage two manifests in one publication transaction. Their stamps
        // are equal, and the fork must include either both or neither.
        let mut publication = observer.transaction().unwrap();
        for (base, count) in [(3i64, 4i32), (7, 2)] {
            publication.execute(
                "INSERT INTO kafka_diskless.batches (partition_id, base_offset, record_count, object_key, digest, size_bytes)
                 VALUES ($1, $2, $3, 'staged', $4, 100)", &[&log_id, &base, &count, &&[71u8; 32][..]],
            ).unwrap();
            publication
                .execute(
                    "UPDATE kafka_diskless.root_partitions SET next_offset = $2 WHERE id = $1",
                    &[&log_id, &(base + i64::from(count))],
                )
                .unwrap();
        }
        let cutoff = publication
            .query_one("SELECT clock_timestamp(), pg_backend_pid()", &[])
            .unwrap();
        let point: SystemTime = cutoff.get(0);
        thread::scope(|scope| {
            let fork = scope.spawn(|| at(point));
            wait_for_waiter(&mut publication, cutoff.get(1));
            publication.commit().unwrap();
            assert_eq!(fork.join().unwrap().unwrap().fork_offset, 3);
        });
        let second_commit: SystemTime = observer.query_one(
            "SELECT pg_xact_commit_timestamp(xmin) FROM kafka_diskless.batches WHERE partition_id = $1 AND base_offset = 3",
            &[&log_id],
        ).unwrap().get(0);
        assert!(second_commit > point);
        assert_eq!(
            at(second_commit - Duration::from_nanos(1))
                .unwrap()
                .fork_offset,
            3
        );
        assert_eq!(at(second_commit).unwrap().fork_offset, 9);
        let mut aborted = observer.transaction().unwrap();
        aborted
            .execute(
                "UPDATE kafka_diskless.root_partitions SET next_offset = 100 WHERE id = $1",
                &[&log_id],
            )
            .unwrap();
        aborted.rollback().unwrap();
        let rows = observer.query(
            "SELECT end_offset, committed_at FROM kafka_diskless.root_checkpoints WHERE partition_id = $1 ORDER BY end_offset",
            &[&log_id],
        ).unwrap();
        let history: Vec<(i64, SystemTime)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
        assert_eq!(
            history,
            [
                (0, created),
                (3, first_commit),
                (7, second_commit),
                (9, second_commit)
            ]
        );
    }

    #[test]
    #[ignore = "requires disposable PostgreSQL with track_commit_timestamp=on"]
    fn gaps_require_a_new_floor_and_clock_regressions_fail_closed() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let root = Catalog::open(&url, store).unwrap();
        let name = Uuid::new_v4().to_string();
        let topic = root.create(&name, 1, false).unwrap();
        let log_id = partition_id(&root, topic.id, 0);
        let (pid, _) = root.init_producer().unwrap();
        let item = batch(pid, 0, 2, 8);
        assert_eq!(root.publish(&name, 0, &item), Ok(0));
        let mut observer = connect(&config(&url).unwrap()).unwrap();
        let now = |c: &mut Client| {
            c.query_one("SELECT clock_timestamp()", &[])
                .unwrap()
                .get::<_, SystemTime>(0)
        };
        let before_gap = now(&mut observer);
        // Simulate a crash followed by xid reuse. A 32-bit cast alone would
        // now resolve to an unrelated transaction with the same low bits.
        observer
            .execute(
                "UPDATE kafka_diskless.root_checkpoints SET publication_xid =
             ((pg_current_xact_id()::text::numeric + 4294967296)::text)::xid8, committed_at = NULL
             WHERE partition_id = $1 AND end_offset = 2",
                &[&log_id],
            )
            .unwrap();
        let at = |time| create_branch_at(&url, &Uuid::new_v4().to_string(), ROOT, &name, time);
        assert_eq!(
            at(before_gap).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let recovered = Catalog::open(&url, store).unwrap();
        assert_eq!(
            at(before_gap).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(at(now(&mut observer)).unwrap().fork_offset, 2);
        assert_eq!(recovered.publish(&name, 0, &item), Ok(0));
        observer.execute(
            "UPDATE kafka_diskless.root_checkpoints SET committed_at = clock_timestamp() + interval '1 day'
             WHERE partition_id = $1 AND end_offset = 2", &[&log_id],
        ).unwrap();
        assert_eq!(recovered.publish(&name, 0, &batch(pid, 2, 1, 9)), Ok(2));
        assert_eq!(
            at(now(&mut observer)).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            create_branch(&url, &Uuid::new_v4().to_string(), ROOT, &name)
                .unwrap()
                .fork_offset,
            3
        );
    }

    fn wait_for_waiter(tx: &mut Transaction<'_>, blocker: i32) {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let waiting: bool = tx
                .query_one(
                    "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted
                     AND $1 = ANY(pg_blocking_pids(pid)))",
                    &[&blocker],
                )
                .unwrap()
                .get(0);
            if waiting {
                return;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no session waiting on {blocker}"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn fork_waits_for_an_inflight_multi_record_append() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let writer = Catalog::open(&url, store).unwrap();
        let name = Uuid::new_v4().to_string();
        let branch = Uuid::new_v4().to_string();
        let empty_branch = Uuid::new_v4().to_string();
        writer.create(&name, 1, false).unwrap();
        assert_eq!(
            create_branch(&url, &empty_branch, ROOT, &name)
                .unwrap()
                .fork_offset,
            0
        );
        let (producer, _) = writer.init_producer().unwrap();
        let mut lock_client = connect(&config(&url).unwrap()).unwrap();
        let writer_pid: i32 = writer
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        thread::scope(|scope| {
            // Hold the producer lock to stop publish after it has locked the partition.
            let mut lock = lock_client.transaction().unwrap();
            let blocker: i32 = lock.query_one(
                "SELECT pg_backend_pid() FROM kafka_diskless.producers WHERE id = $1 FOR UPDATE",
                &[&producer],
            ).unwrap().get(0);
            let append = scope.spawn(|| writer.publish(&name, 0, &batch(producer, 0, 42, 7)));
            wait_for_waiter(&mut lock, blocker);
            let fork = scope.spawn(|| create_branch(&url, &branch, ROOT, &name));
            wait_for_waiter(&mut lock, writer_pid);
            lock.commit().unwrap();

            assert_eq!(append.join().unwrap(), Ok(0));
            assert_eq!(fork.join().unwrap().unwrap().fork_offset, 42);
        });
        let child = Catalog::open_branch(&url, store, &branch).unwrap();
        let (end, refs) = child.refs(&name, 0, 41, 1).unwrap();
        assert_eq!((end, refs.len(), refs[0].base), (42, 1, 0));
        let empty = Catalog::open_branch(&url, store, &empty_branch).unwrap();
        assert!(empty.refs(&name, 0, 0, 1).unwrap().1.is_empty());
        let (empty_pid, _) = empty.init_producer().unwrap();
        assert_eq!(empty.publish(&name, 0, &batch(empty_pid, 0, 1, 9)), Ok(0));
        assert_eq!(
            child.publish(&name, 0, &batch(empty_pid, 0, 1, 9)),
            Err(ResponseError::UnknownProducerId.code())
        );
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn fork_shares_exactly_its_committed_prefix() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let open = |branch: &str| Catalog::open_branch(&url, store, branch).unwrap();
        let root = open(ROOT);
        let name = Uuid::new_v4().to_string();
        let branch = Uuid::new_v4().to_string();
        let root_topic = root.create(&name, 1, false).unwrap();
        let (root_pid, _) = root.init_producer().unwrap();
        assert_eq!(root.publish(&name, 0, &batch(root_pid, 0, 3, 1)), Ok(0));

        assert!(Catalog::open_branch(&url, store, &branch).is_err());
        assert_eq!(
            create_branch(&url, &branch, ROOT, &name)
                .unwrap()
                .fork_offset,
            3
        );
        assert_eq!(
            create_branch(&url, &branch, ROOT, &name)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(
            create_branch(&url, "nested", &branch, &name)
                .unwrap_err()
                .kind(),
            io::ErrorKind::Unsupported
        );
        assert_eq!(
            create_branch(&url, &branch, ROOT, "unknown/root/topic")
                .unwrap_err()
                .kind(),
            io::ErrorKind::NotFound
        );

        let child = open(&branch);
        let topics = child.topics().unwrap();
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].name, name);
        assert_ne!(topics[0].id, root_topic.id);
        let child_topic = topics[0].id;
        let child_cluster = child.cluster_id.clone();
        assert_ne!(child_cluster, root.cluster_id);
        assert_eq!(
            child.create(&name, 1, false).unwrap_err(),
            ResponseError::TopicAlreadyExists.code()
        );
        assert_eq!(
            child.create("other-topic", 1, true).unwrap_err(),
            ResponseError::PolicyViolation.code()
        );
        let child_log = partition_id(&child, child_topic, 0);
        let copied: i64 = child
            .connection()
            .unwrap()
            .query_one(
                "SELECT count(*) FROM kafka_diskless.branch_batches WHERE partition_id = $1",
                &[&child_log],
            )
            .unwrap()
            .get(0);
        assert_eq!(copied, 0);
        assert_eq!(root.publish(&name, 0, &batch(root_pid, 3, 3, 2)), Ok(3));
        assert_eq!(child.end(&name, 0), Ok(3));
        let (child_pid, _) = child.init_producer().unwrap();
        assert_eq!(
            child.publish(&name, 0, &batch(root_pid, 0, 1, 3)),
            Err(ResponseError::UnknownProducerId.code())
        );
        assert_eq!(
            root.publish(&name, 0, &batch(child_pid, 0, 1, 4)),
            Err(ResponseError::UnknownProducerId.code())
        );
        assert_eq!(child.publish(&name, 0, &batch(child_pid, 0, 2, 5)), Ok(3));
        drop(child);

        let reopened = open(&branch);
        assert_eq!(reopened.cluster_id, child_cluster);
        assert_eq!(reopened.topics().unwrap()[0].id, child_topic);
        assert_eq!(
            reopened.publish(&name, 0, &batch(child_pid, 0, 2, 5)),
            Ok(3)
        );
        let (end, rows) = reopened.refs(&name, 0, 1, 200).unwrap();
        assert_eq!(end, 5);
        assert_eq!(
            rows.iter()
                .map(|r| (r.base, r.digest[0]))
                .collect::<Vec<_>>(),
            [(0, 1), (3, 5)]
        );
        assert_eq!(reopened.refs(&name, 0, 3, 1).unwrap().1[0].digest, [5; 32]);
        assert_eq!(reopened.refs(&name, 0, 0, 150).unwrap().1.len(), 1);
        assert_eq!(root.refs(&name, 0, 3, 1).unwrap().1[0].digest, [2; 32]);
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn branch_partitions_have_independent_prefixes_and_producer_sequences() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let store = "catalog-integration-test";
        let root = Catalog::open(&url, store).unwrap();
        let orders = Uuid::new_v4().to_string();
        let payments = Uuid::new_v4().to_string();
        let excluded = Uuid::new_v4().to_string();
        let branch = Uuid::new_v4().to_string();
        let root_orders = root.create(&orders, 3, false).unwrap();
        let root_payments = root.create(&payments, 2, false).unwrap();
        assert_eq!(root.create(&excluded, -1, false).unwrap().partitions, 1);

        let metadata = |catalog: &Catalog| {
            catalog
                .topics()
                .unwrap()
                .into_iter()
                .map(|t| (t.name, (t.id, t.partitions)))
                .collect::<BTreeMap<_, _>>()
        };
        let root_topics = metadata(&root);
        assert_eq!(root_topics[&orders], (root_orders.id, 3));
        assert_eq!(root_topics[&payments], (root_payments.id, 2));
        let (root_pid, _) = root.init_producer().unwrap();
        assert_eq!(root.publish(&orders, 0, &batch(root_pid, 0, 2, 1)), Ok(0));
        assert_eq!(root.publish(&orders, 1, &batch(root_pid, 0, 5, 7)), Ok(0));
        assert_eq!(root.publish(&payments, 0, &batch(root_pid, 0, 4, 2)), Ok(0));
        assert_eq!(
            create_branch_partitions(&url, &branch, ROOT, &[&orders, &payments], None).unwrap(),
            [
                (orders.clone(), 0, 2),
                (orders.clone(), 1, 5),
                (orders.clone(), 2, 0),
                (payments.clone(), 0, 4),
                (payments.clone(), 1, 0)
            ]
        );
        let child = Catalog::open_branch(&url, store, &branch).unwrap();
        let child_topics = metadata(&child);
        assert_eq!(child_topics.len(), 2);
        assert_eq!((child_topics[&orders].1, child_topics[&payments].1), (3, 2));
        assert_ne!(child_topics[&orders].0, child_topics[&payments].0);
        assert_ne!(child_topics[&orders].0, root_orders.id);
        assert_ne!(child_topics[&payments].0, root_payments.id);
        assert_ne!(child.cluster_id, root.cluster_id);
        assert_eq!(child.end(&excluded, 0), Err(UNKNOWN_PARTITION));
        assert_eq!(
            child.refs(&excluded, 0, 0, 100).err(),
            Some(UNKNOWN_PARTITION)
        );

        assert_eq!(root.publish(&orders, 0, &batch(root_pid, 2, 1, 3)), Ok(2));
        assert_eq!(root.publish(&orders, 1, &batch(root_pid, 5, 1, 8)), Ok(5));
        assert_eq!(root.publish(&payments, 0, &batch(root_pid, 4, 1, 4)), Ok(4));
        assert_eq!(child.end(&orders, 0), Ok(2));
        assert_eq!(child.end(&orders, 1), Ok(5));
        assert_eq!(child.end(&orders, 2), Ok(0));
        assert_eq!(child.end(&payments, 0), Ok(4));

        let (child_pid, _) = child.init_producer().unwrap();
        let orders_batch = batch(child_pid, 0, 3, 5);
        let payments_batch = batch(child_pid, 0, 2, 6);
        for (catalog, pid) in [(&root, root_pid), (&child, child_pid)] {
            for invalid in [-1, 3] {
                assert_eq!(catalog.end(&orders, invalid), Err(UNKNOWN_PARTITION));
                assert_eq!(
                    catalog.refs(&orders, invalid, 0, 100).err(),
                    Some(UNKNOWN_PARTITION)
                );
                assert_eq!(
                    catalog.publish(&orders, invalid, &batch(pid, 0, 1, 9)),
                    Err(UNKNOWN_PARTITION)
                );
            }
        }
        assert_eq!(child.publish(&orders, 0, &orders_batch), Ok(2));
        assert_eq!(child.publish(&orders, 1, &orders_batch), Ok(5));
        assert_eq!(child.publish(&orders, 2, &orders_batch), Ok(0));
        assert_eq!(child.publish(&payments, 0, &payments_batch), Ok(4));
        assert_eq!(
            child.publish(&excluded, 0, &orders_batch),
            Err(UNKNOWN_PARTITION)
        );
        reconnect(&child, &root);
        assert_eq!(metadata(&child), child_topics);
        assert_eq!(child.publish(&orders, 0, &orders_batch), Ok(2));
        assert_eq!(child.publish(&orders, 1, &orders_batch), Ok(5));
        assert_eq!(child.publish(&orders, 2, &orders_batch), Ok(0));
        assert_eq!(child.publish(&payments, 0, &payments_batch), Ok(4));

        let read = |catalog: &Catalog, name, partition, from| {
            let (end, rows) = catalog.refs(name, partition, from, 200).unwrap();
            let offsets = rows
                .iter()
                .map(|r| (r.base, r.digest[0]))
                .collect::<Vec<_>>();
            (end, offsets)
        };
        assert_eq!(read(&child, &orders, 0, 1), (5, vec![(0, 1), (2, 5)]));
        assert_eq!(read(&child, &orders, 1, 4), (8, vec![(0, 7), (5, 5)]));
        assert_eq!(read(&child, &orders, 2, 0), (3, vec![(0, 5)]));
        assert_eq!(read(&child, &payments, 0, 3), (6, vec![(0, 2), (4, 6)]));
        assert_eq!(read(&child, &payments, 1, 0), (0, vec![]));
        assert_eq!(read(&root, &orders, 0, 2), (3, vec![(2, 3)]));
        assert_eq!(read(&root, &orders, 1, 5), (6, vec![(5, 8)]));
        assert_eq!(read(&root, &orders, 2, 0), (0, vec![]));
        assert_eq!(read(&root, &payments, 0, 4), (5, vec![(4, 4)]));
    }

    #[test]
    #[ignore = "requires disposable PostgreSQL with track_commit_timestamp=on"]
    fn packed_publication_is_atomic_and_rejects_only_invalid_jobs() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let db = Catalog::open(&url, "catalog-integration-test").unwrap();
        let name = Uuid::new_v4().to_string();
        let topic = db.create(&name, 2, false).unwrap();
        let (pid, _) = db.init_producer().unwrap();
        let key = Uuid::new_v4().to_string();
        let packed = |seq, count, digest, offset| {
            let mut b = batch(pid, seq, count, digest);
            b.key.clone_from(&key);
            b.object_offset = offset;
            b
        };
        let first = packed(0, 3, 11, 0);
        let conflict = packed(0, 3, 12, 100);
        let second = packed(3, 1, 13, 200);
        let skipped = packed(8, 1, 14, 300);
        let other = packed(0, 1, 15, 400);
        let requests = [
            (name.as_str(), 1, &other),
            (&name, 0, &first),
            (&name, 0, &first),
            (&name, 0, &conflict),
            (&name, 0, &skipped),
            (&name, 2, &first),
            (&name, 0, &second),
        ];
        let expected = [
            Ok(0),
            Ok(0),
            Ok(0),
            Err(SEQUENCE_ERROR),
            Err(SEQUENCE_ERROR),
            Err(UNKNOWN_PARTITION),
            Ok(3),
        ];
        assert_eq!(db.publish_group(&requests).unwrap(), expected);
        assert_eq!(db.publish_group(&requests).unwrap(), expected);
        assert_eq!((db.end(&name, 0), db.end(&name, 1)), (Ok(4), Ok(1)));
        let mut client = db.connection().unwrap();
        let manifests = client.query_one(
            "SELECT count(*), count(DISTINCT xmin::text) FROM kafka_diskless.batches WHERE object_key=$1",
            &[&key],
        ).unwrap();
        assert_eq!(
            (manifests.get::<_, i64>(0), manifests.get::<_, i64>(1)),
            (3, 1)
        );
        let seals = client.query_one(
            "SELECT count(*), count(committed_at), count(DISTINCT committed_at)
             FROM kafka_diskless.root_checkpoints c JOIN kafka_diskless.root_partitions p ON p.id=c.partition_id
             WHERE p.topic_id=$1 AND c.end_offset>0",
            &[&topic.id],
        ).unwrap();
        assert_eq!(
            (
                seals.get::<_, i64>(0),
                seals.get::<_, i64>(1),
                seals.get::<_, i64>(2)
            ),
            (2, 2, 1)
        );
    }

    #[test]
    #[ignore = "set KAFKA_DISKLESS_TEST_DATABASE_URL to a disposable PostgreSQL database"]
    fn concurrent_publication_and_persistent_producer_state() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let open = || Catalog::open(&url, "catalog-integration-test").unwrap();
        let first = open();
        let second = open();
        let name = Uuid::new_v4().to_string();
        for invalid in [-2, 0, MAX_PARTITIONS + 1] {
            assert_eq!(
                first.create(&name, invalid, false).unwrap_err(),
                ResponseError::InvalidPartitions.code()
            );
        }
        assert_eq!(
            first
                .create(&name, MAX_PARTITIONS, true)
                .unwrap()
                .partitions,
            MAX_PARTITIONS
        );
        assert_eq!(first.end(&name, 0), Err(UNKNOWN_PARTITION));
        let topic = first.create(&name, 1, false).unwrap();
        assert_eq!(second.create(&name, 1, false).unwrap_err(), 36);
        assert_eq!(second.cluster_id, first.cluster_id);
        assert!(Catalog::open(&url, "different-store").is_err());

        let (pid, epoch) = first.init_producer().unwrap();
        assert_eq!(epoch, 0);
        let barrier = Barrier::new(2);
        let race = |catalog: &Catalog| {
            let retry = batch(pid, 0, 3, 42);
            barrier.wait();
            catalog.publish(&name, 0, &retry)
        };
        thread::scope(|scope| {
            let left = scope.spawn(|| race(&first));
            let right = scope.spawn(|| race(&second));
            assert_eq!(left.join().unwrap(), Ok(0));
            assert_eq!(right.join().unwrap(), Ok(0));
        });

        let (end, refs) = second.refs(&name, 0, 1, 1).unwrap();
        assert_eq!((end, refs.len(), refs[0].base), (3, 1, 0));
        assert_eq!(refs[0].digest, [42; 32]);
        assert_eq!(
            second.publish(&name, 0, &batch(pid, 0, 3, 43)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(
            second.publish(&name, 0, &batch(pid, 0, 2, 42)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(
            second.publish(&name, 0, &batch(pid, 4, 1, 44)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(second.publish(&name, 0, &batch(i64::MAX, 0, 3, 0)), Err(59));
        let mut fenced = batch(pid, 3, 1, 0);
        fenced.epoch = 1;
        assert_eq!(second.publish(&name, 0, &fenced), Err(47));
        assert_eq!(second.end(&name, 0), Ok(3));

        drop(second);
        let recovered = open();
        assert!(
            recovered
                .topics()
                .unwrap()
                .iter()
                .any(|t| t.name == name && t.id == topic.id)
        );
        assert_eq!(recovered.publish(&name, 0, &batch(pid, 0, 3, 42)), Ok(0));
        for sequence in 3..8 {
            assert_eq!(
                recovered.publish(&name, 0, &batch(pid, sequence, 1, 44)),
                Ok(i64::from(sequence))
            );
        }
        assert_eq!(
            recovered.publish(&name, 0, &batch(pid, 0, 3, 42)),
            Err(SEQUENCE_ERROR)
        );
        assert_eq!(recovered.publish(&name, 0, &batch(pid, 3, 1, 44)), Ok(3));
        assert_eq!(recovered.end(&name, 0), Ok(8));

        let (next_pid, _) = recovered.init_producer().unwrap();
        assert_ne!(pid, next_pid);
        // Large synthetic counts exercise sequence rollover without allocating record payloads.
        assert_eq!(
            first.publish(&name, 0, &batch(next_pid, 0, i32::MAX, 50)),
            Ok(8)
        );
        assert_eq!(
            first.publish(&name, 0, &batch(next_pid, i32::MAX, 2, 51)),
            Ok(8 + i64::from(i32::MAX))
        );
        assert_eq!(
            first.publish(&name, 0, &batch(next_pid, 1, 1, 52)),
            Ok(10 + i64::from(i32::MAX))
        );

        let mut ordinary = batch(-1, -1, 1, 53);
        ordinary.epoch = -1;
        let last = 11 + i64::from(i32::MAX);
        assert_eq!(first.publish(&name, 0, &ordinary), Ok(last));
        assert_eq!(first.publish(&name, 0, &ordinary), Ok(last + 1));
        assert_eq!(first.refs(&name, 0, last, 100).unwrap().1.len(), 1);
        assert_eq!(first.refs(&name, 0, last + 2, 100).unwrap().1.len(), 0);
        assert_eq!(first.refs(&name, 0, last + 3, 100).err(), Some(1));

        for offset in last + 2..last + 66 {
            assert_eq!(first.publish(&name, 0, &ordinary), Ok(offset));
        }
        let (end, page) = first.refs(&name, 0, last, 6550).unwrap();
        assert_eq!((end, page.len(), page[64].base), (last + 66, 65, last + 64));

        // Lose the database connection between requests. An in-flight request may fail
        // once, but subsequent requests must reconnect to the same durable catalog.
        reconnect(&first, &recovered);
        assert_eq!(first.end(&name, 0), Ok(end));
    }

    fn reconnect(catalog: &Catalog, observer: &Catalog) {
        let backend: i32 = catalog
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        let killed: bool = observer
            .connection()
            .unwrap()
            .query_one("SELECT pg_terminate_backend($1)", &[&backend])
            .unwrap()
            .get(0);
        assert!(killed);
        for _ in 0..10 {
            thread::sleep(Duration::from_millis(25));
            let mut handle = catalog.connection().unwrap();
            if let Ok(row) = handle.query_one("SELECT pg_backend_pid()", &[])
                && row.get::<_, i32>(0) != backend
            {
                break;
            }
        }
        let connected: i32 = catalog
            .connection()
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .unwrap()
            .get(0);
        assert_ne!(connected, backend);
    }
}
