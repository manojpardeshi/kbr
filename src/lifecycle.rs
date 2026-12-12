//! Diskless retention and object collection.
mod policy;
use crate::blob::Blob;
use crate::branch::ROOT;
use crate::catalog_db::{config, connect, database_error, prepare_schema};
pub use policy::RetentionPolicy;
use postgres::Client;
use std::io;
use uuid::Uuid;

fn catalog(url: &str) -> io::Result<Client> {
    let mut client = connect(&config(url)?)?;
    let mut tx = client.transaction().map_err(database_error)?;
    prepare_schema(&mut tx)?;
    let root = tx
        .query_opt(
            "SELECT version FROM kafka_diskless.cluster WHERE singleton",
            &[],
        )
        .map_err(database_error)?
        .ok_or_else(|| missing("root catalog"))?;
    if root.get::<_, i16>(0) != 1 {
        return Err(io::Error::other("unsupported diskless catalog version"));
    }
    tx.commit().map_err(database_error)?;
    Ok(client)
}

fn missing(item: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, format!("unknown {item}"))
}

pub fn delete_branch(url: &str, name: &str) -> io::Result<()> {
    if name == ROOT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "prod is a permanent root",
        ));
    }
    let mut client = catalog(url)?;
    let mut tx = client.transaction().map_err(database_error)?;
    let id: Uuid = tx
        .query_opt(
            "SELECT cluster_id FROM kafka_diskless.branches WHERE name=$1 FOR UPDATE",
            &[&name],
        )
        .map_err(database_error)?
        .ok_or_else(|| missing("branch"))?
        .get(0);
    // Prevent a publisher that already obtained its partition lock from
    // inserting a suffix row after the DELETE below has taken its snapshot.
    tx.query(
        "SELECT p.id FROM kafka_diskless.branch_partitions p
              JOIN kafka_diskless.branch_topics t ON p.topic_id=t.topic_id
              WHERE t.cluster_id=$1 ORDER BY p.id FOR UPDATE OF p",
        &[&id],
    )
    .map_err(database_error)?;
    for sql in [
        "DELETE FROM kafka_diskless.branch_batches b USING kafka_diskless.branch_partitions p,kafka_diskless.branch_topics t WHERE b.partition_id=p.id AND p.topic_id=t.topic_id AND t.cluster_id=$1",
        "DELETE FROM kafka_diskless.branch_partitions p USING kafka_diskless.branch_topics t WHERE p.topic_id=t.topic_id AND t.cluster_id=$1",
        "DELETE FROM kafka_diskless.branch_topics WHERE cluster_id=$1",
        "DELETE FROM kafka_diskless.branch_producers WHERE cluster_id=$1",
        "DELETE FROM kafka_diskless.group_offsets WHERE cluster_id=$1",
        "DELETE FROM kafka_diskless.group_membership WHERE cluster_id=$1",
        "DELETE FROM kafka_diskless.branches WHERE cluster_id=$1",
    ] {
        tx.execute(sql, &[&id]).map_err(database_error)?;
    }
    tx.execute(
        "UPDATE kafka_diskless.catalog_activity SET branch_deletes=branch_deletes+1 WHERE singleton",
        &[],
    )
    .map_err(database_error)?;
    tx.commit().map_err(database_error)
}

/// Advance to the last complete batch boundary at or before the requested offset.
/// Metadata for retry sequences remains durable. Descendants retain their own starts.
pub fn retain_partition(
    url: &str,
    branch: &str,
    topic: &str,
    index: i32,
    before: i64,
) -> io::Result<i64> {
    let mut client = catalog(url)?;
    let mut tx = client.transaction().map_err(database_error)?;
    let root = branch == ROOT;
    let table = if root {
        "root_partitions"
    } else {
        "branch_partitions"
    };
    let row = if root {
        tx.query_opt("SELECT p.id,p.start_offset,p.next_offset,p.id,0::bigint
            FROM kafka_diskless.root_partitions p JOIN kafka_diskless.topics t ON t.id=p.topic_id
            WHERE t.name=$1 AND p.partition_index=$2 FOR UPDATE OF p", &[&topic,&index])
    } else {
        tx.query_opt("SELECT p.id,p.start_offset,p.next_offset,p.parent_partition_id,p.fork_offset
            FROM kafka_diskless.branch_partitions p JOIN kafka_diskless.branch_topics bt ON bt.topic_id=p.topic_id
            JOIN kafka_diskless.topics t ON t.id=bt.parent_topic_id
            JOIN kafka_diskless.branches b ON b.cluster_id=bt.cluster_id
            WHERE t.name=$1 AND p.partition_index=$2 AND b.name=$3 FOR UPDATE OF p",
            &[&topic,&index,&branch])
    }.map_err(database_error)?.ok_or_else(|| missing("branch topic partition"))?;
    let (id, start, end, parent, fork): (Uuid, i64, i64, Uuid, i64) =
        (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4));
    if !(0..=end).contains(&before) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "retention offset is outside the log",
        ));
    }
    let new_start = if before <= start {
        start
    } else if before == end {
        end
    } else {
        let (source, log) = if root || before < fork {
            ("batches", parent)
        } else {
            ("branch_batches", id)
        };
        tx.query_one(
            &format!(
                "SELECT base_offset FROM kafka_diskless.{source} WHERE partition_id=$1
                     AND base_offset <= $2 ORDER BY base_offset DESC LIMIT 1"
            ),
            &[&log, &before],
        )
        .map_err(database_error)?
        .get(0)
    };
    if new_start > start {
        tx.execute(
            &format!("UPDATE kafka_diskless.{table} SET start_offset=$2 WHERE id=$1"),
            &[&id, &new_start],
        )
        .map_err(database_error)?;
    }
    tx.commit().map_err(database_error)?;
    Ok(new_start)
}

fn owned_key(key: &str, owner: Uuid) -> bool {
    let Some((prefix, file)) = key.split_once('/') else {
        return false;
    };
    prefix == owner.to_string()
        && file
            .strip_suffix(".batch")
            .and_then(|id| Uuid::parse_str(id).ok())
            .is_some_and(|id| file == format!("{id}.batch"))
}

// Advisory locks are database-local. Readers and uploaders hold a shared lock
// through their final Blob GET or manifest commit.
pub const PIN_OBJECTS: &str = "SELECT pg_advisory_lock_shared(1801545313, 2)";
pub const UNPIN_OBJECTS: &str = "SELECT pg_advisory_unlock_shared(1801545313, 2)";

fn object_store(client: &mut Client) -> io::Result<Blob> {
    let blobs = Blob::open()?;
    let identity: String = client
        .query_one(
            "SELECT store_identity FROM kafka_diskless.cluster WHERE singleton",
            &[],
        )
        .map_err(database_error)?
        .get(0);
    if identity != blobs.identity() {
        return Err(io::Error::other(
            "diskless catalog uses a different object store",
        ));
    }
    Ok(blobs)
}

// Bound client memory and the size of each PostgreSQL array parameter. A
// listing can include keys from before inventory registration was introduced.
const GC_PAGE_KEYS: usize = 256;

#[derive(Default)]
struct Sweep {
    collected: u64,
    deleted: i64,
}

impl Sweep {
    fn visit_keys(
        &mut self,
        client: &mut Client,
        blobs: &Blob,
        keys: &[String],
        min_age_secs: u32,
    ) -> io::Result<()> {
        client
            .execute(
                "INSERT INTO kafka_diskless.object_inventory(object_key)
                 SELECT unnest($1::text[]) ON CONFLICT DO NOTHING",
                &[&keys],
            )
            .map_err(database_error)?;
        // An indexed existence probe per listed key avoids scanning the full
        // root and branch manifests for every inventory page.
        let candidates = client
            .query(
                "SELECT i.object_key FROM kafka_diskless.object_inventory i
                 LEFT JOIN LATERAL (
                     SELECT true AS reachable FROM kafka_diskless.reachable_objects r
                     WHERE r.object_key = i.object_key LIMIT 1
                 ) live ON true
                 WHERE i.object_key = ANY($1) AND live.reachable IS NULL
                   AND i.registered_at <= statement_timestamp() - $2::bigint * interval '1 second'",
                &[&keys, &i64::from(min_age_secs)],
            )
            .map_err(database_error)?;
        for row in candidates {
            let key: String = row.get(0);
            let mut tx = client.transaction().map_err(database_error)?;
            tx.query_one("SELECT pg_advisory_xact_lock(1801545313,2)", &[])
                .map_err(database_error)?;
            tx.query_one(
                "SELECT deleted FROM kafka_diskless.object_inventory WHERE object_key=$1 FOR UPDATE",
                &[&key],
            )
            .map_err(database_error)?;
            // A reader or publisher may have finished while this candidate was
            // waiting on the pin. Recheck with a fresh READ COMMITTED snapshot.
            if tx
                .query_opt(
                    "SELECT 1 FROM kafka_diskless.reachable_objects WHERE object_key=$1 LIMIT 1",
                    &[&key],
                )
                .map_err(database_error)?
                .is_some()
            {
                continue;
            }
            tx.execute(
                "UPDATE kafka_diskless.object_inventory SET deleted=true WHERE object_key=$1",
                &[&key],
            )
            .map_err(database_error)?;
            // Persist the publication fence before the irreversible provider call.
            tx.commit().map_err(database_error)?;
            if blobs.delete_if_exists(&key)? {
                self.deleted += 1;
            }
            self.collected += 1;
        }
        Ok(())
    }
}

pub fn collect_objects(url: &str, min_age_secs: u32) -> io::Result<u64> {
    let mut client = catalog(url)?;
    let blobs = object_store(&mut client)?;
    // Serialize sweeps so concurrent collectors count each physical deletion once.
    client
        .query_one("SELECT pg_advisory_lock(1801545313,3)", &[])
        .map_err(database_error)?;
    let owners = client
        .query(
            "SELECT id FROM kafka_diskless.object_owners ORDER BY id",
            &[],
        )
        .map_err(database_error)?;
    let mut sweep = Sweep::default();
    let mut keys = Vec::with_capacity(GC_PAGE_KEYS);
    for owner in owners {
        let id: Uuid = owner.get(0);
        // A tombstoned key can reappear after a provider timed out during PUT.
        blobs.visit_prefix(&id.to_string(), |key| {
            if owned_key(key, id) {
                keys.push(key.to_owned());
                if keys.len() == GC_PAGE_KEYS {
                    sweep.visit_keys(&mut client, &blobs, &keys, min_age_secs)?;
                    keys.clear();
                }
            }
            Ok(())
        })?;
    }
    if !keys.is_empty() {
        sweep.visit_keys(&mut client, &blobs, &keys, min_age_secs)?;
    }
    client
        .execute(
            "UPDATE kafka_diskless.catalog_activity SET gc_runs=gc_runs+1, gc_objects=gc_objects+$1 WHERE singleton",
            &[&sweep.deleted],
        )
        .map_err(database_error)?;
    Ok(sweep.collected)
}
