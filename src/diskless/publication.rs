//! Publish a single packed object. Its partition heads, manifest rows and
//! producer retry answers become visible in one PostgreSQL transaction.
use super::{
    BatchRef, Catalog, SEQUENCE_ERROR, STORAGE_ERROR, UNKNOWN_PARTITION, seal_committed_roots,
    storage_error,
};
use kafka_protocol::error::ResponseError;
use postgres::Transaction;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use uuid::Uuid;

type Request<'a> = (&'a str, i32, &'a BatchRef);

struct ProducerWindow {
    epoch: i16,
    recent: VecDeque<Previous>,
}

struct Previous {
    base: i64,
    sequence: i32,
    count: i32,
    digest: [u8; 32],
}

impl ProducerWindow {
    fn previous(&self, batch: &BatchRef) -> Result<Option<i64>, i16> {
        if self.epoch != batch.epoch {
            return Err(ResponseError::InvalidProducerEpoch.code());
        }
        let expected = self.recent.front().map_or(0, |b| {
            ((b.sequence as u32 + b.count as u32) & i32::MAX as u32) as i32
        });
        if batch.sequence == expected {
            return Ok(None);
        }
        self.recent
            .iter()
            .find(|b| {
                b.sequence == batch.sequence && b.count == batch.count && b.digest == batch.digest
            })
            .map(|b| Some(b.base))
            .ok_or(SEQUENCE_ERROR)
    }
}

struct LockedPartitions {
    // Indexed by the original job position. A missing row is a per-job error.
    ids: Vec<Option<Uuid>>,
    ends: BTreeMap<Uuid, i64>,
    mirrored: BTreeSet<Uuid>,
}

impl Catalog {
    pub(in crate::diskless) fn publish_group(
        &self,
        requests: &[Request<'_>],
    ) -> Result<Vec<Result<i64, i16>>, i16> {
        let _timer = kafka_rust_core::metrics::Operation::PgPublish.start();
        let mut client = self.connection()?;
        let mut tx = client.transaction().map_err(storage_error)?;
        let mut heads = self.lock_partitions(&mut tx, requests)?;
        let mut producers = self.producer_windows(&mut tx, requests, &heads.ids)?;
        let mut inserts = Vec::with_capacity(requests.len());
        let mut touched = BTreeSet::new();
        let mut updated = BTreeMap::new();

        // Evaluate in queue order. Each accepted append immediately enters the
        // in-memory five-batch window, including for retries in this same pack.
        let results = requests
            .iter()
            .zip(heads.ids)
            .map(|(&(_, _, batch), id)| {
                if batch.count <= 0
                    || batch.size <= 0
                    || batch.key.is_empty()
                    || batch.object_offset < 0
                {
                    return Err(ResponseError::InvalidRecord.code());
                }
                let id = id.ok_or(UNKNOWN_PARTITION)?;
                if heads.mirrored.contains(&id) {
                    return Err(ResponseError::PolicyViolation.code());
                }
                let producer = match batch.producer_id {
                    -1 if batch.epoch == -1 && batch.sequence == -1 => None,
                    pid if pid >= 0 && batch.epoch >= 0 && batch.sequence >= 0 => {
                        let window = producers
                            .get_mut(&(id, pid))
                            .ok_or(ResponseError::UnknownProducerId.code())?;
                        if let Some(base) = window.previous(batch)? {
                            touched.insert(id);
                            return Ok(base);
                        }
                        Some(window)
                    }
                    _ => return Err(ResponseError::InvalidRecord.code()),
                };
                let head = heads
                    .ends
                    .get_mut(&id)
                    .expect("locked partition has an end");
                let base = *head;
                *head = base
                    .checked_add(i64::from(batch.count))
                    .ok_or(STORAGE_ERROR)?;
                if let Some(window) = producer {
                    window.recent.push_front(Previous {
                        base,
                        sequence: batch.sequence,
                        count: batch.count,
                        digest: batch.digest,
                    });
                    window.recent.truncate(5);
                }
                inserts.push((id, base, batch));
                updated.insert(id, *head);
                touched.insert(id);
                Ok(base)
            })
            .collect();

        if !inserts.is_empty() {
            self.insert_manifests(&mut tx, &inserts)?;
            let (ids, ends): (Vec<_>, Vec<_>) = updated.into_iter().unzip();
            let table = if self.is_child() {
                "branch_partitions"
            } else {
                "root_partitions"
            };
            tx.execute(
                &format!("UPDATE kafka_diskless.{table} p SET next_offset=u.end_offset
                          FROM unnest($1::uuid[], $2::bigint[]) AS u(id,end_offset) WHERE p.id=u.id"),
                &[&ids, &ends],
            ).map_err(storage_error)?;
        }
        tx.commit().map_err(storage_error)?;
        if !self.is_child() && !touched.is_empty() {
            // Exact retries can also finish a seal lost after an earlier commit.
            seal_committed_roots(&mut client, &touched.into_iter().collect::<Vec<_>>());
        }
        Ok(results)
    }

    fn lock_partitions(
        &self,
        tx: &mut Transaction<'_>,
        requests: &[Request<'_>],
    ) -> Result<LockedPartitions, i16> {
        let (names, indices): (Vec<_>, Vec<_>) = requests
            .iter()
            .map(|&(name, index, _)| (name, index))
            .unzip();
        // Forks, group commits and branch deletion acquire partition locks in
        // this same UUID order, independent of Kafka request order.
        let rows = if let Some(child) = &self.child {
            tx.query(
                "SELECT r.ordinality,p.id,p.next_offset,false
                 FROM unnest($1::text[], $2::integer[]) WITH ORDINALITY AS r(name,idx,ordinality)
                 JOIN kafka_diskless.topics t ON t.name=r.name
                 JOIN kafka_diskless.branch_topics bt ON bt.parent_topic_id=t.id AND bt.cluster_id=$3
                 JOIN kafka_diskless.branch_partitions p ON p.topic_id=bt.topic_id AND p.partition_index=r.idx
                 ORDER BY p.id FOR UPDATE OF p",
                &[&names, &indices, &child.cluster_id],
            )
        } else {
            tx.query(
                "SELECT r.ordinality,p.id,p.next_offset,t.source_topic_id IS NOT NULL
                 FROM unnest($1::text[], $2::integer[]) WITH ORDINALITY AS r(name,idx,ordinality)
                 JOIN kafka_diskless.topics t ON t.name=r.name
                 JOIN kafka_diskless.root_partitions p ON p.topic_id=t.id AND p.partition_index=r.idx
                 ORDER BY p.id FOR UPDATE OF p",
                &[&names, &indices],
            )
        }.map_err(storage_error)?;
        let mut heads = LockedPartitions {
            ids: vec![None; requests.len()],
            ends: BTreeMap::new(),
            mirrored: BTreeSet::new(),
        };
        for row in rows {
            let index = row.get::<_, i64>(0) as usize - 1;
            let id = row.get(1);
            if row.get::<_, bool>(3) {
                heads.mirrored.insert(id);
            }
            heads.ids[index] = Some(id);
            heads.ends.insert(id, row.get(2));
        }
        Ok(heads)
    }

    fn producer_windows(
        &self,
        tx: &mut Transaction<'_>,
        requests: &[Request<'_>],
        ids: &[Option<Uuid>],
    ) -> Result<BTreeMap<(Uuid, i64), ProducerWindow>, i16> {
        let pairs: BTreeSet<_> = requests
            .iter()
            .zip(ids)
            .filter_map(|(&(_, _, batch), &id)| {
                id.filter(|_| batch.producer_id >= 0)
                    .map(|id| (id, batch.producer_id))
            })
            .collect();
        let mut windows = BTreeMap::new();
        if pairs.is_empty() {
            return Ok(windows);
        }
        let (ids, producers): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        let (table, scope) = if self.is_child() {
            ("branch_producers", "AND p.cluster_id=$3")
        } else {
            ("producers", "")
        };
        let sql = format!(
            "SELECT r.partition_id,p.id,p.epoch,b.base_offset,b.base_sequence,b.record_count,b.digest
             FROM unnest($1::uuid[], $2::bigint[]) AS r(partition_id,producer_id)
             JOIN kafka_diskless.{table} p ON p.id=r.producer_id {scope}
             LEFT JOIN LATERAL (
                 SELECT base_offset,base_sequence,record_count,digest FROM {}
                 WHERE partition_id=r.partition_id AND producer_id=p.id AND producer_epoch=p.epoch
                 ORDER BY base_offset DESC LIMIT 5
             ) b ON true ORDER BY p.id,b.base_offset DESC FOR SHARE OF p", self.batch_table()
        );
        let rows = if let Some(child) = &self.child {
            tx.query(&sql, &[&ids, &producers, &child.cluster_id])
        } else {
            tx.query(&sql, &[&ids, &producers])
        }
        .map_err(storage_error)?;
        for row in rows {
            let window =
                windows
                    .entry((row.get(0), row.get(1)))
                    .or_insert_with(|| ProducerWindow {
                        epoch: row.get(2),
                        recent: VecDeque::new(),
                    });
            if let Some(base) = row.get::<_, Option<i64>>(3) {
                window.recent.push_back(Previous {
                    base,
                    sequence: row.get(4),
                    count: row.get(5),
                    digest: row
                        .get::<_, &[u8]>(6)
                        .try_into()
                        .map_err(|_| STORAGE_ERROR)?,
                });
            }
        }
        Ok(windows)
    }

    fn insert_manifests(
        &self,
        tx: &mut Transaction<'_>,
        inserts: &[(Uuid, i64, &BatchRef)],
    ) -> Result<(), i16> {
        let ids: Vec<_> = inserts.iter().map(|&(id, _, _)| id).collect();
        let bases: Vec<_> = inserts.iter().map(|&(_, base, _)| base).collect();
        let keys: Vec<_> = inserts.iter().map(|(_, _, b)| b.key.as_str()).collect();
        let offsets: Vec<_> = inserts.iter().map(|(_, _, b)| b.object_offset).collect();
        let counts: Vec<_> = inserts.iter().map(|(_, _, b)| b.count).collect();
        let digests: Vec<_> = inserts
            .iter()
            .map(|(_, _, b)| b.digest.as_slice())
            .collect();
        let sizes: Vec<_> = inserts.iter().map(|(_, _, b)| b.size).collect();
        let pids: Vec<_> = inserts
            .iter()
            .map(|(_, _, b)| (b.producer_id >= 0).then_some(b.producer_id))
            .collect();
        let epochs: Vec<_> = inserts
            .iter()
            .map(|(_, _, b)| (b.producer_id >= 0).then_some(b.epoch))
            .collect();
        let sequences: Vec<_> = inserts
            .iter()
            .map(|(_, _, b)| (b.producer_id >= 0).then_some(b.sequence))
            .collect();
        let timestamps: Vec<_> = inserts.iter().map(|(_, _, b)| b.max_timestamp).collect();
        tx.execute(
            &format!("INSERT INTO {} (partition_id,base_offset,object_key,object_offset,record_count,
                      digest,size_bytes,producer_id,producer_epoch,base_sequence,max_timestamp)
                      SELECT * FROM unnest($1::uuid[], $2::bigint[], $3::text[], $4::bigint[], $5::integer[],
                      $6::bytea[], $7::integer[], $8::bigint[], $9::smallint[], $10::integer[], $11::bigint[])", self.batch_table()),
            &[&ids,&bases,&keys,&offsets,&counts,&digests,&sizes,&pids,&epochs,&sequences,&timestamps]
        ).map_err(storage_error)?;
        Ok(())
    }
}
