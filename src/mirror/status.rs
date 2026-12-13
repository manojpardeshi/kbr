//! Sample the durable mirror head between the source's earliest and latest offset reads.
use super::source::Source;
use chrono::{DateTime, SecondsFormat, Utc};
use kafka_rust_core::catalog_db::{config, connect, database_error};
use serde::Serialize;
use std::io::{self, Write};
use std::time::SystemTime;
use uuid::Uuid;

#[derive(Serialize)]
struct Report<'a> {
    topic: &'a str,
    source_cluster_id: String,
    source_topic_id: Uuid,
    sample_started_at: String,
    sample_completed_at: String,
    partitions: Vec<Partition>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    CaughtUp,
    Behind,
    RetentionGap,
    SourceTruncated,
}

#[derive(Serialize)]
struct Partition {
    partition: usize,
    source_start: i64,
    source_end: i64,
    mirror_next: i64,
    lag_offsets: Option<i64>,
    state: State,
}

impl Partition {
    fn new(partition: usize, source_start: i64, source_end: i64, mirror_next: i64) -> Self {
        let (state, lag_offsets) = if mirror_next < source_start {
            (State::RetentionGap, None)
        } else if mirror_next > source_end {
            (State::SourceTruncated, None)
        } else if mirror_next == source_end {
            (State::CaughtUp, Some(0))
        } else {
            (State::Behind, Some(source_end - mirror_next))
        };
        Self {
            partition,
            source_start,
            source_end,
            mirror_next,
            lag_offsets,
            state,
        }
    }
}

fn timestamp() -> String {
    DateTime::<Utc>::from(SystemTime::now()).to_rfc3339_opts(SecondsFormat::Millis, true)
}

pub(super) fn run(bootstrap: &str, topic: &str) -> io::Result<()> {
    let url = std::env::var("KAFKA_POSTGRES_URL").map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "KAFKA_POSTGRES_URL is required",
        )
    })?;
    let mut client = connect(&config(&url)?)?;
    let mut source = Source::open(bootstrap, topic)?;
    let sample_started_at = timestamp();
    let (bounds, rows) = source.bounds_around(|| {
        // A single SELECT observes all durable heads at one MVCC snapshot.
        // This also works with SELECT-only credentials and a stopped worker.
        client
            .query(
                "SELECT t.source_cluster_id,t.source_topic_id,p.partition_index,p.next_offset
                 FROM kafka_diskless.topics t JOIN kafka_diskless.root_partitions p ON p.topic_id=t.id
                 WHERE t.name=$1 ORDER BY p.partition_index",
                &[&topic],
            )
            .map_err(database_error)
    })?;
    let sample_completed_at = timestamp();
    let first = rows.first().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotFound,
            "topic missing from the mirror catalog",
        )
    })?;
    let cluster = first.get::<_, Option<&str>>(0);
    let id = first.get::<_, Option<Uuid>>(1);
    if cluster.is_none() || id.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "catalog topic is not a mirror",
        ));
    }
    if cluster != Some(source.cluster_id.as_str()) || id != Some(source.topic_id) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "mirror source cluster or topic ID changed",
        ));
    }
    if rows.len() != bounds.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "mirror source partition count changed",
        ));
    }
    let mut partitions = Vec::with_capacity(rows.len());
    for (index, (row, (start, end))) in rows.iter().zip(bounds).enumerate() {
        if row.get::<_, i32>(2) as usize != index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete mirror partition catalog",
            ));
        }
        partitions.push(Partition::new(index, start, end, row.get(3)));
    }
    let report = Report {
        topic,
        source_cluster_id: source.cluster_id,
        source_topic_id: source.topic_id,
        sample_started_at,
        sample_completed_at,
        partitions,
    };
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &report)?;
    writeln!(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lag_uses_exclusive_offsets_and_marks_unrecoverable_ranges() {
        for (start, end, next, state, lag) in [
            (4, 4, 4, State::CaughtUp, Some(0)),
            (4, 20, 20, State::CaughtUp, Some(0)),
            (4, 20, 4, State::Behind, Some(16)),
            (4, 20, 17, State::Behind, Some(3)),
            (4, 20, 3, State::RetentionGap, None),
            (4, 20, 21, State::SourceTruncated, None),
            (0, i64::MAX, 0, State::Behind, Some(i64::MAX)),
        ] {
            let result = Partition::new(2, start, end, next);
            assert_eq!((result.state, result.lag_offsets), (state, lag));
        }
    }
}
