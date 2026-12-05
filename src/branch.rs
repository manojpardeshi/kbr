//! Metadata-only forks of selected root topics at committed batch boundaries.
use postgres::Transaction;
use std::collections::{HashMap, HashSet};
use std::io;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

use crate::catalog_db::{config, connect, database_error, prepare_schema};

pub const ROOT: &str = "prod";

#[derive(Debug)]
pub struct Fork {
    /// Exclusive offset of the inherited prefix and first possible child write.
    pub fork_offset: i64,
}

pub fn create_branch(url: &str, name: &str, parent: &str, topic: &str) -> io::Result<Fork> {
    single_topic(url, name, parent, topic, None)
}

/// Fork at the last complete root publication committed at or before this instant.
pub fn create_branch_at(
    url: &str,
    name: &str,
    parent: &str,
    topic: &str,
    at: SystemTime,
) -> io::Result<Fork> {
    single_topic(url, name, parent, topic, Some(at))
}

fn single_topic(
    url: &str,
    name: &str,
    parent: &str,
    topic: &str,
    at: Option<SystemTime>,
) -> io::Result<Fork> {
    let offsets = create_branch_topics(url, name, parent, &[topic], at)?;
    Ok(Fork {
        fork_offset: offsets[0].1,
    })
}

fn floor_cutoff(at: SystemTime) -> io::Result<SystemTime> {
    // The postgres driver truncates toward its 2000 epoch. Floor explicitly so
    // even pre-2000 submicrosecond cutoffs cannot include a later checkpoint.
    let delta = at.duration_since(UNIX_EPOCH);
    let (distance, before_epoch) = match delta {
        Ok(d) => (d, false),
        Err(e) => (e.duration(), true),
    };
    if (before_epoch && distance > Duration::from_secs(62_135_596_800))
        || (!before_epoch && distance.as_secs() > 253_402_300_799)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "UTC instant is outside supported range",
        ));
    }
    let nanos = distance.subsec_nanos() % 1000;
    let remainder = if before_epoch {
        (1000 - nanos) % 1000
    } else {
        nanos
    };
    Ok(at - Duration::from_nanos(u64::from(remainder)))
}

/// Fork selected single-partition topics, returning their exclusive offsets in
/// caller order. Multi-partition selection requires `create_branch_partitions`.
pub fn create_branch_topics(
    url: &str,
    name: &str,
    parent: &str,
    topics: &[&str],
    at: Option<SystemTime>,
) -> io::Result<Vec<(String, i64)>> {
    let partitions = fork(url, name, parent, topics, at, true)?;
    Ok(partitions
        .into_iter()
        .map(|(topic, _, end)| (topic, end))
        .collect())
}

/// Fork every partition of the selected topics at one instant, or at their
/// locked heads. Results follow the requested topic order, then partition index.
pub fn create_branch_partitions(
    url: &str,
    name: &str,
    parent: &str,
    topics: &[&str],
    at: Option<SystemTime>,
) -> io::Result<Vec<(String, i32, i64)>> {
    fork(url, name, parent, topics, at, false)
}

struct RootTopic {
    id: Uuid,
    partitions: Vec<RootPartition>,
}

struct RootPartition {
    id: Uuid,
    index: i32,
    start: i64,
    end: i64,
}

fn fork(
    url: &str,
    name: &str,
    parent: &str,
    topics: &[&str],
    at: Option<SystemTime>,
    single_partition_only: bool,
) -> io::Result<Vec<(String, i32, i64)>> {
    if parent != ROOT {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "only forks from prod are supported",
        ));
    }
    if name == ROOT
        || !(1..=249).contains(&name.len())
        || matches!(name, "." | "..")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid or reserved branch name",
        ));
    }
    if topics.is_empty() || topics.iter().collect::<HashSet<_>>().len() != topics.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "select at least one topic and specify each topic only once",
        ));
    }
    let at = at.map(floor_cutoff).transpose()?;
    let mut client = connect(&config(url)?)?;
    let mut tx = client.transaction().map_err(database_error)?;
    let root_exists: bool = tx
        .query_one(
            "SELECT to_regclass('kafka_diskless.cluster') IS NOT NULL",
            &[],
        )
        .map_err(database_error)?
        .get(0);
    if !root_exists {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "root catalog does not exist",
        ));
    }
    let cluster = tx
        .query_opt(
            "SELECT version
         FROM kafka_diskless.cluster WHERE singleton",
            &[],
        )
        .map_err(database_error)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "root catalog does not exist"))?;
    if cluster.get::<_, i16>(0) != 1 {
        return Err(io::Error::other("unsupported diskless catalog version"));
    }
    // Upgrade a v1 catalog even when its broker is offline.
    if !crate::catalog_db::schema_current(&mut tx)? {
        // Release the catalog probe's relation locks before taking the DDL lock.
        tx.commit().map_err(database_error)?;
        tx = client.transaction().map_err(database_error)?;
        prepare_schema(&mut tx)?;
        tx.commit().map_err(database_error)?;
        crate::catalog_db::recover_root_history(&mut client)?;
        tx = client.transaction().map_err(database_error)?;
    }
    let mut roots = lock_partitions(&mut tx, topics, single_partition_only)?;
    if let Some(instant) = at {
        check_cutoff(&mut tx, instant)?;
        for root in roots.values_mut() {
            for partition in &mut root.partitions {
                partition.end = historical_offset(&mut tx, partition.id, partition.end, instant)?;
                if partition.end < partition.start {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "fork predates retained root history",
                    ));
                }
            }
        }
    }
    let cluster_id = Uuid::new_v4();
    let created = tx
        .execute(
            "INSERT INTO kafka_diskless.branches (name, cluster_id)
             VALUES ($1, $2) ON CONFLICT (name) DO NOTHING",
            &[&name, &cluster_id],
        )
        .map_err(database_error)?;
    if created == 0 {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "branch already exists",
        ));
    }
    let mut offsets = Vec::new();
    for &name in topics {
        let root = &roots[name];
        let child_topic = Uuid::new_v4();
        tx.execute(
            "INSERT INTO kafka_diskless.branch_topics (cluster_id, topic_id, parent_topic_id)
             VALUES ($1, $2, $3)",
            &[&cluster_id, &child_topic, &root.id],
        )
        .map_err(database_error)?;
        for partition in &root.partitions {
            tx.execute(
                "INSERT INTO kafka_diskless.branch_partitions
                 (id, topic_id, parent_partition_id, partition_index, fork_offset, next_offset, start_offset)
                 VALUES ($1, $2, $3, $4, $5, $5, $6)",
                &[
                    &Uuid::new_v4(),
                    &child_topic,
                    &partition.id,
                    &partition.index,
                    &partition.end,
                    &partition.start,
                ],
            )
            .map_err(database_error)?;
            offsets.push((name.to_owned(), partition.index, partition.end));
        }
    }
    // Current-head forks hold every selected parent partition lock. Offset
    // commits take shared locks on those same rows before changing a position.
    // A historical log cut has no historical consumer checkpoint to inherit.
    if at.is_none() {
        tx.execute(
            "INSERT INTO kafka_diskless.group_offsets
             (cluster_id, group_id, partition_id, committed_offset, leader_epoch, metadata)
             SELECT bt.cluster_id, o.group_id, p.id, least(o.committed_offset, p.fork_offset),
                    CASE WHEN o.committed_offset > p.fork_offset THEN -1 ELSE o.leader_epoch END, o.metadata
             FROM kafka_diskless.branch_topics bt
             JOIN kafka_diskless.branch_partitions p ON p.topic_id=bt.topic_id
             JOIN kafka_diskless.group_offsets o ON o.partition_id=p.parent_partition_id
             WHERE bt.cluster_id=$1 AND o.cluster_id=(SELECT cluster_id FROM kafka_diskless.cluster WHERE singleton)",
            &[&cluster_id],
        ).map_err(database_error)?;
    }
    tx.execute(
        "UPDATE kafka_diskless.catalog_activity SET forks=forks+1 WHERE singleton",
        &[],
    )
    .map_err(database_error)?;
    tx.commit().map_err(database_error)?;
    Ok(offsets)
}

fn lock_partitions(
    tx: &mut Transaction<'_>,
    topics: &[&str],
    single_partition_only: bool,
) -> io::Result<HashMap<String, RootTopic>> {
    // Lock every selected partition before reading its history. UUIDs are
    // immutable and give overlapping forks a consistent lock order.
    let rows = tx
        .query(
            "SELECT t.name, t.id, p.id, p.partition_index, p.next_offset,p.start_offset
             FROM kafka_diskless.topics t JOIN kafka_diskless.root_partitions p ON p.topic_id = t.id
             WHERE t.name = ANY($1) ORDER BY p.id FOR UPDATE OF p",
            &[&topics],
        )
        .map_err(database_error)?;
    let mut roots: HashMap<String, RootTopic> = HashMap::new();
    for row in rows {
        let topic = roots.entry(row.get(0)).or_insert_with(|| RootTopic {
            id: row.get(1),
            partitions: Vec::new(),
        });
        topic.partitions.push(RootPartition {
            id: row.get(2),
            index: row.get(3),
            end: row.get(4),
            start: row.get(5),
        });
    }
    if roots.len() != topics.len() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "unknown root topic or missing partitions",
        ));
    }
    for topic in roots.values_mut() {
        topic.partitions.sort_unstable_by_key(|p| p.index);
        for (expected, partition) in topic.partitions.iter().enumerate() {
            if partition.index as usize != expected {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing root partition",
                ));
            }
        }
        if single_partition_only && topic.partitions.len() != 1 {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "use create_branch_partitions for multi-partition topics",
            ));
        }
    }
    Ok(roots)
}

fn check_cutoff(tx: &mut Transaction<'_>, at: SystemTime) -> io::Result<()> {
    let limits = tx.query_one(
        "SELECT current_setting('track_commit_timestamp') = 'on', $1::timestamptz > transaction_timestamp()",
        &[&at],
    ).map_err(database_error)?;
    if !limits.get::<_, bool>(0) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "historical forks require PostgreSQL track_commit_timestamp=on",
        ));
    }
    if limits.get::<_, bool>(1) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "requested instant is in the future",
        ));
    }
    Ok(())
}

fn historical_offset(
    tx: &mut Transaction<'_>,
    id: Uuid,
    head: i64,
    at: SystemTime,
) -> io::Result<i64> {
    tx.query_one(
        "SELECT kafka_diskless.seal_root_checkpoints($1, false)",
        &[&id],
    )
    .map_err(database_error)?;
    let integrity = tx.query_one(
        "SELECT EXISTS (SELECT FROM kafka_diskless.root_checkpoints WHERE partition_id = $1 AND clock_regressed),
                (SELECT max(end_offset) FROM kafka_diskless.root_checkpoints WHERE partition_id = $1)",
        &[&id],
    ).map_err(database_error)?;
    if integrity.get::<_, bool>(0) || integrity.get::<_, Option<i64>>(1) != Some(head) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "root checkpoint history is inconsistent",
        ));
    }
    tx.query_opt(
        "WITH retained AS (
             SELECT committed_at FROM kafka_diskless.root_checkpoints
              WHERE partition_id = $1 AND committed_at IS NOT NULL
                AND end_offset >= (SELECT max(end_offset) FROM kafka_diskless.root_checkpoints
                                    WHERE partition_id = $1 AND starts_history)
              ORDER BY end_offset LIMIT 1
         )
         SELECT end_offset FROM kafka_diskless.root_checkpoints
          WHERE partition_id = $1 AND committed_at BETWEEN (SELECT committed_at FROM retained) AND $2
          ORDER BY committed_at DESC, end_offset DESC LIMIT 1",
        &[&id, &at],
    )
    .map_err(database_error)?
    .map(|r| r.get(0))
    .ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "requested instant is outside retained root history",
        )
    })
}
