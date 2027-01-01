use crate::endpoint::Node;
use crate::storage::Log;
use crate::wake::Wake;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use uuid::Uuid;

const UNKNOWN_PARTITION: i16 = 3;
const STORAGE_ERROR: i16 = 56;
pub(crate) const MAX_PARTITIONS: i32 = 4096;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Topic {
    pub name: String,
    pub id: Uuid,
    pub partitions: i32,
}

#[derive(Debug)]
pub(crate) struct PartitionFetch {
    pub start: i64,
    pub end: i64,
    pub records: Vec<u8>,
    /// The partition exhausted its response budget. A long poll should return
    /// this prefix so the consumer can advance its cursor.
    pub at_limit: bool,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u8,
    cluster_id: String,
    topics: Vec<Topic>,
}

struct TopicState {
    metadata: Topic,
    partitions: Vec<Arc<Mutex<Log>>>,
}

struct Single {
    cluster_id: String,
    dir: PathBuf,
    segment_bytes: u64,
    catalog: RwLock<BTreeMap<String, TopicState>>,
    _lock: File,
}

pub(crate) fn valid_name(name: &str) -> bool {
    (1..=249).contains(&name.len())
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn save_manifest(dir: &Path, cluster: &str, topics: Vec<Topic>) -> io::Result<()> {
    let tmp = dir.join("metadata.tmp");
    let mut file = File::create(&tmp)?;
    serde_json::to_writer(
        &mut file,
        &Manifest {
            version: 1,
            cluster_id: cluster.to_owned(),
            topics,
        },
    )?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(tmp, dir.join("metadata.json"))?;
    File::open(dir)?.sync_all()
}

fn load_partitions(
    dir: &Path,
    topic: &Topic,
    segment_bytes: u64,
    new: bool,
) -> io::Result<TopicState> {
    let root = dir.join(topic.id.to_string());
    if new {
        fs::create_dir(&root)?;
    }
    let mut partitions = Vec::with_capacity(topic.partitions as usize);
    for n in 0..topic.partitions {
        let path = root.join(n.to_string());
        if new {
            fs::create_dir(&path)?;
        } else if !path.is_dir() {
            return Err(invalid_data(
                "partition directory missing from persisted topic",
            ));
        }
        partitions.push(Arc::new(Mutex::new(Log::open(&path, segment_bytes)?)));
    }
    if new {
        File::open(&root)?.sync_all()?;
        File::open(dir)?.sync_all()?;
    }
    Ok(TopicState {
        metadata: topic.clone(),
        partitions,
    })
}

impl Single {
    fn open(dir: &Path, segment_bytes: u64) -> io::Result<Self> {
        crate::storage::ensure_directory(dir)?;
        let lock = lock_directory(dir)?;
        let manifest: Manifest = match File::open(dir.join("metadata.json")) {
            Ok(file) => serde_json::from_reader(file)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if fs::read_dir(dir)?
                    .collect::<Result<Vec<_>, _>>()?
                    .iter()
                    .any(|e| e.file_name() != "broker.lock" && e.file_name() != "metadata.tmp")
                {
                    return Err(invalid_data("missing metadata in nonempty data directory"));
                }
                let cluster_id = Uuid::new_v4().to_string();
                save_manifest(dir, &cluster_id, Vec::new())?;
                Manifest {
                    version: 1,
                    cluster_id,
                    topics: Vec::new(),
                }
            }
            Err(e) => return Err(e),
        };
        if manifest.version != 1 || manifest.cluster_id.is_empty() {
            return Err(invalid_data("invalid broker metadata"));
        }
        let mut catalog = BTreeMap::new();
        let mut ids = HashSet::new();
        for topic in manifest.topics {
            if !valid_name(&topic.name)
                || !(1..=MAX_PARTITIONS).contains(&topic.partitions)
                || catalog.contains_key(&topic.name)
                || !ids.insert(topic.id)
            {
                return Err(invalid_data("invalid topic metadata"));
            }
            catalog.insert(
                topic.name.clone(),
                load_partitions(dir, &topic, segment_bytes, false)?,
            );
        }
        Ok(Self {
            cluster_id: manifest.cluster_id,
            dir: dir.to_owned(),
            segment_bytes,
            catalog: RwLock::new(catalog),
            _lock: lock,
        })
    }

    pub fn topics(&self) -> Vec<Topic> {
        self.catalog
            .read()
            .expect("topic catalog lock")
            .values()
            .map(|t| t.metadata.clone())
            .collect()
    }

    pub fn create(&self, name: &str, partitions: i32, validate_only: bool) -> Result<Topic, i16> {
        if !valid_name(name) {
            return Err(17);
        }
        let partitions = if partitions == -1 { 1 } else { partitions };
        if !(1..=MAX_PARTITIONS).contains(&partitions) {
            return Err(37);
        }
        let mut catalog = self.catalog.write().map_err(|_| STORAGE_ERROR)?;
        if catalog.contains_key(name) {
            return Err(36);
        }
        let topic = Topic {
            name: name.into(),
            id: Uuid::new_v4(),
            partitions,
        };
        if validate_only {
            return Ok(topic);
        }
        let state =
            load_partitions(&self.dir, &topic, self.segment_bytes, true).map_err(store_error)?;
        let mut metadata: Vec<_> = catalog.values().map(|t| t.metadata.clone()).collect();
        metadata.push(topic.clone());
        if let Err(error) = save_manifest(&self.dir, &self.cluster_id, metadata) {
            // A rename may already have succeeded. Stop accepting requests until recovery
            // reloads the authoritative catalog, so a later create cannot overwrite it.
            eprintln!("unrecoverable catalog write failure: {error}");
            std::process::exit(1);
        }
        catalog.insert(name.to_owned(), state);
        Ok(topic)
    }

    fn partition(&self, name: &str, n: i32) -> Result<Arc<Mutex<Log>>, i16> {
        let catalog = self.catalog.read().map_err(|_| STORAGE_ERROR)?;
        let topic = catalog.get(name).ok_or(UNKNOWN_PARTITION)?;
        topic
            .partitions
            .get(usize::try_from(n).map_err(|_| UNKNOWN_PARTITION)?)
            .cloned()
            .ok_or(UNKNOWN_PARTITION)
    }

    pub fn append(&self, name: &str, n: i32, data: &[u8]) -> Result<i64, i16> {
        self.partition(name, n)?
            .lock()
            .map_err(|_| STORAGE_ERROR)?
            .append(data)
            .map_err(|e| match e.kind() {
                io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput => 2,
                io::ErrorKind::Unsupported => 76,
                _ => store_error(e),
            })
    }
    pub fn fetch(
        &self,
        name: &str,
        n: i32,
        offset: i64,
        max_bytes: usize,
    ) -> Result<(i64, Vec<u8>), i16> {
        let partition = self.partition(name, n)?;
        let log = partition.lock().map_err(|_| STORAGE_ERROR)?;
        let data = log.fetch(offset, max_bytes).map_err(|e| {
            if e.kind() == io::ErrorKind::InvalidInput {
                1
            } else {
                store_error(e)
            }
        })?;
        Ok((log.end_offset(), data))
    }
    pub fn end_offset(&self, name: &str, n: i32) -> Result<i64, i16> {
        Ok(self
            .partition(name, n)?
            .lock()
            .map_err(|_| STORAGE_ERROR)?
            .end_offset())
    }
    pub fn offset_at(&self, name: &str, n: i32, timestamp: i64) -> Result<(i64, i64), i16> {
        self.partition(name, n)?
            .lock()
            .map_err(|_| STORAGE_ERROR)?
            .offset_at(timestamp)
            .map_err(store_error)
    }
}

fn lock_directory(dir: &Path) -> io::Result<File> {
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("broker.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock)?;
    Ok(lock)
}

enum Mode {
    Diskless(Box<crate::diskless::Diskless>),
    Single(Single),
}

pub struct Broker {
    pub cluster_id: String,
    pub nodes: Vec<Node>,
    pub min_insync_replicas: usize,
    mode: Mode,
    pub(crate) wake: Arc<Wake>,
}

pub struct Leadership {
    pub leader: i32,
    pub epoch: i32,
    pub isr: Vec<i32>,
}

pub(crate) enum Append {
    Ready(i64),
    Queued(crate::diskless::Pending),
}

impl Append {
    pub fn wait(self) -> Result<i64, i16> {
        match self {
            Self::Ready(offset) => Ok(offset),
            Self::Queued(pending) => pending.wait(),
        }
    }
}

impl Broker {
    pub fn open(dir: &Path, segment_bytes: u64, host: String, port: i32) -> io::Result<Self> {
        let single = Single::open(dir, segment_bytes)?;
        Ok(Self {
            cluster_id: single.cluster_id.clone(),
            nodes: vec![Node { id: 1, host, port }],
            min_insync_replicas: 1,
            mode: Mode::Single(single),
            wake: Arc::default(),
        })
    }

    pub fn open_diskless(host: String, port: i32, branch: &str) -> io::Result<Self> {
        let store = crate::diskless::Diskless::open(branch)?;
        Ok(Self {
            cluster_id: store.cluster_id().to_owned(),
            nodes: vec![Node { id: 1, host, port }],
            min_insync_replicas: 1,
            wake: Wake::listen(&store.db)?,
            mode: Mode::Diskless(Box::new(store)),
        })
    }

    pub fn diskless(&self) -> bool {
        matches!(self.mode, Mode::Diskless(_))
    }

    pub(crate) fn catalog_activity(
        &self,
    ) -> io::Result<Option<kafka_rust_core::catalog_db::CatalogActivity>> {
        match &self.mode {
            Mode::Diskless(d) => d.db.activity().map(Some),
            _ => Ok(None),
        }
    }

    pub(crate) fn group_catalog(&self) -> Result<&crate::diskless::catalog::Catalog, i16> {
        match &self.mode {
            Mode::Diskless(d) => Ok(&d.db),
            _ => Err(kafka_protocol::error::ResponseError::UnsupportedVersion.code()),
        }
    }

    pub fn init_producer(&self) -> Result<(i64, i16), i16> {
        match &self.mode {
            Mode::Diskless(s) => s.init_producer(),
            _ => Err(35),
        }
    }

    pub fn leadership(&self) -> Leadership {
        Leadership {
            leader: 1,
            epoch: 0,
            isr: vec![1],
        }
    }

    pub fn topics(&self) -> Result<Vec<Topic>, i16> {
        match &self.mode {
            Mode::Single(s) => Ok(s.topics()),
            Mode::Diskless(s) => s.topics(),
        }
    }

    pub fn create(&self, name: &str, partitions: i32, validate_only: bool) -> Result<Topic, i16> {
        match &self.mode {
            Mode::Single(s) => s.create(name, partitions, validate_only),
            Mode::Diskless(s) => s.create(name, partitions, validate_only),
        }
    }

    pub fn submit(&self, requests: Vec<(String, i32, bytes::Bytes)>) -> Vec<Result<Append, i16>> {
        match &self.mode {
            Mode::Single(s) => requests
                .into_iter()
                .map(|(name, p, data)| {
                    let offset = s.append(&name, p, &data)?;
                    self.wake.signal(Some((&name, p)));
                    Ok(Append::Ready(offset))
                })
                .collect(),
            Mode::Diskless(s) => s
                .submit(requests)
                .into_iter()
                .map(|r| r.map(Append::Queued))
                .collect(),
        }
    }

    pub fn fetch(
        &self,
        name: &str,
        p: i32,
        offset: i64,
        max_bytes: usize,
    ) -> Result<PartitionFetch, i16> {
        match &self.mode {
            Mode::Single(s) => {
                s.fetch(name, p, offset, max_bytes)
                    .map(|(end, records)| PartitionFetch {
                        start: 0,
                        end,
                        records,
                        at_limit: false,
                    })
            }
            Mode::Diskless(s) => {
                let key = (name.to_owned(), p);
                match self.wake.empty_head(&key, offset) {
                    Ok((start, end)) => Ok(PartitionFetch {
                        start,
                        end,
                        records: Vec::new(),
                        at_limit: false,
                    }),
                    Err(generation) => {
                        let page = s.fetch(name, p, offset, max_bytes)?;
                        self.wake.remember(key, generation, page.start, page.end);
                        Ok(page)
                    }
                }
            }
        }
    }

    pub fn start_offset(&self, name: &str, p: i32) -> Result<i64, i16> {
        match &self.mode {
            Mode::Single(s) => s.end_offset(name, p).map(|_| 0),
            Mode::Diskless(s) => s.db.start_offset(name, p),
        }
    }

    pub fn end_offset(&self, name: &str, p: i32) -> Result<i64, i16> {
        match &self.mode {
            Mode::Single(s) => s.end_offset(name, p),
            Mode::Diskless(s) => s.end_offset(name, p),
        }
    }

    pub fn offset_at(&self, name: &str, p: i32, timestamp: i64) -> Result<(i64, i64), i16> {
        match &self.mode {
            Mode::Single(s) => s.offset_at(name, p, timestamp),
            Mode::Diskless(s) => s.offset_at(name, p, timestamp),
        }
    }
}

fn store_error(e: io::Error) -> i16 {
    eprintln!("storage error: {e}");
    STORAGE_ERROR
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_survives_restart_and_enforces_exclusive_ownership() {
        let dir = tempfile::tempdir().unwrap();
        let open = || Broker::open(dir.path(), 1024, "localhost".into(), 9092);
        let broker = open().unwrap();
        assert!(open().is_err());
        assert_eq!(broker.create("../escape", 1, false).unwrap_err(), 17);
        broker.create("probe", 1, true).unwrap();
        assert!(broker.topics().unwrap().is_empty());
        let topic = broker.create("events", 2, false).unwrap();
        assert_eq!(broker.create("events", 2, false).unwrap_err(), 36);
        let cluster = broker.cluster_id.clone();
        drop(broker);
        let broker = open().unwrap();
        assert_eq!(broker.cluster_id, cluster);
        assert_eq!(broker.topics().unwrap()[0].id, topic.id);
        assert_eq!(broker.end_offset("events", 1), Ok(0));
        assert_eq!(broker.end_offset("events", 2), Err(UNKNOWN_PARTITION));
    }
}
