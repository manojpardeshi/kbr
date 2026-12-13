//! Follow one upstream Kafka topic into the diskless root, preserving source offsets.
mod source;
mod status;

use self::source::Source;
use crate::diskless::{Diskless, MAX_BATCHES, MirrorWriter, OBJECT_TARGET_BYTES, pack_linger};
use bytes::Bytes;
use kafka_rust_core::branch::ROOT;
use sha2::{Digest, Sha256};
use std::io;
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(crate) const USAGE: &str = "kafka-broker mirror [status] --source HOST:PORT --topic TOPIC";

pub(crate) fn run(args: impl Iterator<Item = String>) -> io::Result<()> {
    let mut args = args.peekable();
    let status_only = args.next_if(|argument| argument == "status").is_some();
    let (mut bootstrap, mut topic) = (None, None);
    while let Some(flag) = args.next() {
        let dest = match flag.as_str() {
            "--source" => &mut bootstrap,
            "--topic" => &mut topic,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            _ => return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE)),
        };
        let value = args
            .next()
            .filter(|v| !v.is_empty() && !v.starts_with("--"));
        if dest.is_some() || value.is_none() {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE));
        }
        *dest = value;
    }
    let (Some(bootstrap), Some(topic)) = (bootstrap, topic) else {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, USAGE));
    };
    if status_only {
        status::run(&bootstrap, &topic)
    } else {
        follow(&bootstrap, &topic)
    }
}

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

fn back_off(error: io::Error, delay: &mut Duration) -> io::Result<()> {
    if !source::retryable(&error) {
        return Err(error);
    }
    eprintln!("mirror retry in {} ms: {error}", delay.as_millis());
    thread::sleep(*delay);
    *delay = (*delay * 2).min(MAX_BACKOFF);
    Ok(())
}

fn follow(bootstrap: &str, topic: &str) -> io::Result<()> {
    let linger = pack_linger()?;
    let debug = std::env::var("KBR_MIRROR_LOG").as_deref() == Ok("debug");
    let mut delay = INITIAL_BACKOFF;
    let store = loop {
        match Diskless::open(ROOT) {
            Ok(store) => break store,
            Err(error) => back_off(error, &mut delay)?,
        }
    };
    loop {
        let mut writer = match store.mirror_writer(topic) {
            Ok(writer) => writer,
            Err(error) => {
                back_off(error, &mut delay)?;
                continue;
            }
        };
        loop {
            // On a retry, discard speculative cursors and buffered bytes. A lost
            // commit reply is resolved by reading the heads on the lock-owning session.
            if let Err(error) =
                follow_source(bootstrap, topic, &mut writer, linger, debug, &mut delay)
            {
                back_off(error, &mut delay)?;
            }
            if let Err(error) = writer.check() {
                back_off(error, &mut delay)?;
                break;
            }
        }
    }
}

fn follow_source(
    bootstrap: &str,
    topic: &str,
    writer: &mut MirrorWriter<'_>,
    linger: Duration,
    debug: bool,
    delay: &mut Duration,
) -> io::Result<()> {
    let mut source = Source::open(bootstrap, topic)?;
    let bounds = source.bounds()?;
    let bounds = if writer.exists()? {
        bounds
    } else {
        source.bootstrap_bounds(&bounds)?
    };
    let heads = writer.positions(&source.cluster_id, source.topic_id, &bounds)?;
    let mut cursors = Vec::with_capacity(heads.len());
    for (partition, next) in heads.into_iter().enumerate() {
        let (start, end) = bounds[partition];
        let partition = partition as i32;
        let tail = writer.tail(partition)?;
        let mut epoch = None;
        if let Some((base, last_epoch, digest)) = tail {
            epoch = Some(last_epoch);
            if base >= start {
                let batches = source.fetch(partition, base)?;
                if !batches
                    .first()
                    .is_some_and(|bytes| Sha256::digest(bytes)[..] == digest)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("source history differs at {topic}-{partition} offset {base}"),
                    ));
                }
            }
        }
        eprintln!(
            "mirror ready topic={topic} partition={partition} start={start} source_end={end} next_offset={next}"
        );
        cursors.push((partition, next, epoch));
    }

    let mut pack = Pack::default();
    let mut checked_at = Instant::now();
    loop {
        if checked_at.elapsed() >= Duration::from_secs(5) {
            writer.check()?;
            for ((start, end), &(partition, next, _)) in source.bounds()?.into_iter().zip(&cursors)
            {
                if !(start..=end).contains(&next) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "mirror cursor {next} outside source range {start}..={end} for {topic}-{partition}"
                        ),
                    ));
                }
            }
            checked_at = Instant::now();
        }
        // Long-poll an empty pack. With buffered data, bound the next Fetch
        // by the remaining linger so a quiet source doesn't delay publication.
        let wait = pack.started.map_or(Duration::from_millis(500), |t| {
            linger.saturating_sub(t.elapsed())
        });
        let fetched = source.fetch_many(&cursors, wait.as_millis() as i32)?;
        for (partition, batches) in fetched {
            let (_, next, epoch) = &mut cursors[partition as usize];
            for batch in batches {
                if !pack.batches.is_empty() && pack.bytes + batch.len() > OBJECT_TARGET_BYTES {
                    pack.publish(writer, source.topic_id, topic, debug)?;
                    *delay = INITIAL_BACKOFF;
                }
                // Source checked that the dense header starts at the requested
                // offset, has a positive count and ends without overflow.
                let count = i32::from_be_bytes(batch[57..61].try_into().unwrap());
                *epoch = Some(i32::from_be_bytes(batch[12..16].try_into().unwrap()));
                pack.started.get_or_insert_with(Instant::now);
                pack.bytes += batch.len();
                pack.batches.push((partition, *next, batch));
                *next += i64::from(count);
                if pack.bytes >= OBJECT_TARGET_BYTES || pack.batches.len() == MAX_BATCHES {
                    pack.publish(writer, source.topic_id, topic, debug)?;
                    *delay = INITIAL_BACKOFF;
                }
            }
        }
        if pack.started.is_some_and(|t| t.elapsed() >= linger) {
            pack.publish(writer, source.topic_id, topic, debug)?;
        }
        if pack.batches.is_empty() {
            *delay = INITIAL_BACKOFF;
        }
    }
}

#[derive(Default)]
struct Pack {
    batches: Vec<(i32, i64, Bytes)>,
    bytes: usize,
    started: Option<Instant>,
}

impl Pack {
    fn publish(
        &mut self,
        writer: &mut MirrorWriter<'_>,
        source_topic: Uuid,
        topic: &str,
        debug: bool,
    ) -> io::Result<()> {
        writer.append(source_topic, &self.batches)?;
        if debug {
            eprintln!(
                "DEBUG mirror checkpoint topic={topic} batches={} bytes={}",
                self.batches.len(),
                self.bytes
            );
        }
        self.batches.clear();
        self.bytes = 0;
        self.started = None;
        Ok(())
    }
}
