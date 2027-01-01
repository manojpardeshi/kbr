use super::*;
use kafka_rust_core::branch::ROOT;
use kafka_rust_core::lifecycle::{collect_objects, delete_branch, retain_partition};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

static GC_TEST: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn record(value: u8, pid: i64, seq: i32) -> Bytes {
    let mut raw = vec![0u8; 61];
    raw[16] = 2;
    raw[43..51].copy_from_slice(&pid.to_be_bytes());
    raw[53..57].copy_from_slice(&seq.to_be_bytes());
    raw[57..61].copy_from_slice(&1i32.to_be_bytes());
    raw.extend([14, 0, 0, 0, 1, 2, value, 0]);
    let size = (raw.len() - 12) as i32;
    raw[8..12].copy_from_slice(&size.to_be_bytes());
    let crc = crc32c::crc32c(&raw[21..]);
    raw[17..21].copy_from_slice(&crc.to_be_bytes());
    raw.into()
}

#[test]
#[ignore = "requires disposable KAFKA_POSTGRES_URL and Azure Blob container"]
fn packed_ranges_remain_reachable_through_retention_delete_and_gc() {
    let _isolated = GC_TEST.lock().unwrap();
    let url = std::env::var("KAFKA_POSTGRES_URL").unwrap();
    let root = Diskless::open(ROOT).unwrap();
    let topic = Uuid::new_v4().to_string();
    root.create(&topic, 2, false).unwrap();
    let (pid, _) = root.init_producer().unwrap();
    let a = record(1, pid, 0);
    let b = record(2, pid, 0);
    let results = root.submit(vec![
        (topic.clone(), 0, a.clone()),
        (topic.clone(), 1, b.clone()),
    ]);
    for result in results {
        assert_eq!(result.unwrap().wait(), Ok(0));
    }
    let manifest = |store: &Diskless, p| {
        store
            .db
            .visible_refs(&topic, p, 0, 1024)
            .unwrap()
            .batches
            .pop()
            .unwrap()
    };
    let left = manifest(&root, 0);
    let right = manifest(&root, 1);
    assert_eq!(left.key, right.key);
    assert_eq!(
        (left.object_offset, right.object_offset),
        (0, i64::from(left.size))
    );
    let provider = Blob::open().unwrap();
    assert_eq!(provider.get(&left.key).unwrap(), [&a[..], &b[..]].concat());
    assert_eq!(root.fetch(&topic, 1, 0, 1024).unwrap().records, &b[..]);

    let child_name = Uuid::new_v4().to_string();
    let sibling_name = Uuid::new_v4().to_string();
    let fork = |name: &str| {
        kafka_rust_core::branch::create_branch_partitions(&url, name, ROOT, &[&topic], None)
            .unwrap();
        Diskless::open(name).unwrap()
    };
    let child = fork(&child_name);
    let sibling = fork(&sibling_name);
    let (child_pid, _) = child.init_producer().unwrap();
    let suffix = record(3, child_pid, 0);
    assert_eq!(
        child
            .submit(vec![(topic.clone(), 0, suffix)])
            .pop()
            .unwrap()
            .unwrap()
            .wait(),
        Ok(1)
    );
    let suffix_key = child
        .db
        .visible_refs(&topic, 0, 1, 1024)
        .unwrap()
        .batches
        .pop()
        .unwrap()
        .key;
    for p in 0..2 {
        assert_eq!(retain_partition(&url, ROOT, &topic, p, 1).unwrap(), 1);
    }
    assert_eq!(root.fetch(&topic, 0, 0, 1024).unwrap_err(), 1);
    let recent_name = Uuid::new_v4().to_string();
    let recent = fork(&recent_name);
    assert_eq!(recent.db.start_offset(&topic, 0), Ok(1));
    assert_eq!(recent.fetch(&topic, 0, 0, 1024).unwrap_err(), 1);
    assert_eq!(child.fetch(&topic, 1, 0, 1024).unwrap().records, &b[..]);
    // Both old sequence receipts survive root retention and GC collects the redundant PUT.
    assert_eq!(
        root.submit(vec![(topic.clone(), 0, a.clone())])
            .pop()
            .unwrap()
            .unwrap()
            .wait(),
        Ok(0)
    );
    assert!(collect_objects(&url, 0).unwrap() >= 1);
    assert!(provider.get(&left.key).is_ok());
    delete_branch(&url, &child_name).unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        provider.get(&suffix_key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(provider.get(&left.key).is_ok());
    let replaced = fork(&child_name);
    assert!(child.topics().is_err());
    assert!(child.init_producer().is_err());
    assert!(child.fetch(&topic, 1, 0, 1024).is_err());
    assert!(replaced.topics().is_ok());
    assert_eq!(sibling.fetch(&topic, 0, 0, 1024).unwrap().records, &a[..]);
    assert_eq!(
        retain_partition(&url, &sibling_name, &topic, 0, 1).unwrap(),
        1
    );
    collect_objects(&url, 0).unwrap();
    assert!(provider.get(&left.key).is_ok()); // sibling p1 still pins this pack.
    delete_branch(&url, &sibling_name).unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        provider.get(&left.key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(
        root.submit(vec![(topic.clone(), 0, a)])
            .pop()
            .unwrap()
            .unwrap()
            .wait(),
        Ok(0)
    );
    assert!(delete_branch(&url, ROOT).is_err());
}

#[test]
#[ignore = "requires disposable KAFKA_POSTGRES_URL and Azure Blob container"]
fn gc_rechecks_after_inflight_put_and_resumes_tombstoned_deletes() {
    let _isolated = GC_TEST.lock().unwrap();
    let url = std::env::var("KAFKA_POSTGRES_URL").unwrap();
    let root = Diskless::open(ROOT).unwrap();
    let topic = Uuid::new_v4().to_string();
    root.create(&topic, 1, false).unwrap();
    let (pid, _) = root.init_producer().unwrap();
    let data = record(3, pid, 0);
    let key = format!("{}/{}.batch", root.cluster_id(), Uuid::new_v4());
    let mut pin = root.readers.pin().unwrap();
    pin.register(&key).unwrap();
    root.blobs.put_new(&key, &data).unwrap();
    thread::scope(|scope| {
        let gc = scope.spawn(|| collect_objects(&url, 0));
        let deadline = Instant::now() + Duration::from_secs(20);
        while !root
            .db
            .connection()
            .unwrap()
            .query_one(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE
           database=(SELECT oid FROM pg_database WHERE datname=current_database())
           AND locktype='advisory' AND classid=1801545313 AND objid=2 AND NOT granted)",
                &[],
            )
            .unwrap()
            .get::<_, bool>(0)
        {
            assert!(
                Instant::now() < deadline,
                "collector never waited for uploader"
            );
            thread::sleep(Duration::from_millis(25));
        }
        let reference = BatchRef {
            key: key.clone(),
            object_offset: 0,
            size: data.len() as i32,
            digest: Sha256::digest(&data).into(),
            max_timestamp: 0,
            count: 1,
            producer_id: pid,
            epoch: 0,
            sequence: 0,
        };
        assert_eq!(root.db.publish(&topic, 0, &reference), Ok(0));
        drop(pin);
        gc.join().unwrap().unwrap();
    });
    assert_eq!(root.blobs.get(&key).unwrap(), &data[..]);
    // Simulate termination after the durable GC tombstone but before the DELETE.
    let orphan = format!("{}/{}.batch", root.cluster_id(), Uuid::new_v4());
    root.blobs.put_new(&orphan, &data).unwrap();
    root.db
        .connection()
        .unwrap()
        .execute(
            "INSERT INTO kafka_diskless.object_inventory(object_key,deleted) VALUES($1,true)",
            &[&orphan],
        )
        .unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        root.blobs.get(&orphan).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(root.blobs.get(&key).is_ok());

    // Simulate loss of the uploader's lock session while the packer still owns
    // its Rust guard. Its independent catalog connection must refuse to publish
    // a reference if collection wins this window.
    let lost_key = format!("{}/{}.batch", root.cluster_id(), Uuid::new_v4());
    let mut lost = root.readers.pin().unwrap();
    lost.register(&lost_key).unwrap();
    root.blobs.put_new(&lost_key, &data).unwrap();
    assert!(
        root.db
            .connection()
            .unwrap()
            .query_one("SELECT pg_terminate_backend($1)", &[&lost.backend_pid()])
            .unwrap()
            .get::<_, bool>(0)
    );
    collect_objects(&url, 0).unwrap();
    let fenced = BatchRef {
        key: lost_key.clone(),
        object_offset: 0,
        size: data.len() as i32,
        digest: Sha256::digest(&data).into(),
        max_timestamp: 0,
        count: 1,
        producer_id: pid,
        epoch: 0,
        sequence: 1,
    };
    assert_eq!(root.db.publish(&topic, 0, &fenced), Err(STORAGE_ERROR));
    assert_eq!(root.end_offset(&topic, 0), Ok(1));
    assert_eq!(
        root.blobs.get(&lost_key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    // A delayed PUT that reaches Azure after the first DELETE stays unpublished
    // and is discoverable on the next sweep despite its existing tombstone.
    root.blobs.put_new(&lost_key, &data).unwrap();
    collect_objects(&url, 0).unwrap();
    assert_eq!(
        root.blobs.get(&lost_key).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    drop(lost);
    drop(root.readers.pin().unwrap());
}

#[test]
#[ignore = "requires disposable KAFKA_POSTGRES_URL and Azure Blob container"]
fn gc_discovers_multiple_pages_of_unregistered_objects_and_respects_grace() {
    let _isolated = GC_TEST.lock().unwrap();
    let url = std::env::var("KAFKA_POSTGRES_URL").unwrap();
    let root = Diskless::open(ROOT).unwrap();
    // 257 objects exercise a full 256-key discovery page and a partial page.
    let keys: Vec<_> = (0..257)
        .map(|_| format!("{}/{}.batch", root.cluster_id(), Uuid::new_v4()))
        .collect();
    for key in &keys {
        root.blobs.put_new(key, b"legacy orphan").unwrap();
    }
    let mut client = root.db.connection().unwrap();
    let inventory_count = |client: &mut postgres::Client, deleted: bool| {
        client
            .query_one(
                "SELECT count(*) FROM kafka_diskless.object_inventory
                 WHERE object_key = ANY($1) AND deleted=$2",
                &[&keys, &deleted],
            )
            .unwrap()
            .get::<_, i64>(0)
    };
    collect_objects(&url, 3600).unwrap();
    assert_eq!(inventory_count(&mut client, false), keys.len() as i64);
    assert_eq!(root.blobs.get(&keys[0]).unwrap(), b"legacy orphan");
    collect_objects(&url, 0).unwrap();
    assert_eq!(inventory_count(&mut client, true), keys.len() as i64);
    for key in [&keys[0], keys.last().unwrap()] {
        assert_eq!(
            root.blobs.get(key).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}

#[test]
#[ignore = "requires disposable KAFKA_POSTGRES_URL and Azure Blob container"]
fn mirror_packs_publish_exact_offsets_and_fence_conflicting_retries() {
    let _isolated = GC_TEST.lock().unwrap();
    let url = std::env::var("KAFKA_POSTGRES_URL").unwrap();
    let root = Diskless::open(ROOT).unwrap();
    let name = Uuid::new_v4().to_string();
    let source = Uuid::new_v4();
    let bounds = [(53, 90), (21, 40)];
    let mut worker = root.mirror_writer(&name).unwrap();
    assert!(!worker.exists().unwrap());
    assert!(
        matches!(root.mirror_writer(&name), Err(e) if e.kind() == io::ErrorKind::AlreadyExists)
    );
    assert_eq!(
        worker.positions("upstream", source, &bounds).unwrap(),
        [53, 21]
    );
    assert!(worker.exists().unwrap());
    assert_eq!(root.db.start_offset(&name, 0), Ok(53));
    assert_eq!(worker.tail(1).unwrap(), None);
    assert!(
        worker
            .positions("upstream", Uuid::new_v4(), &bounds)
            .is_err()
    );
    assert!(worker.positions("other", source, &bounds).is_err());
    assert!(worker.positions("upstream", source, &bounds[..1]).is_err());
    assert!(root.db.check_writable(&name, 0).is_err());
    let ordinary = Uuid::new_v4().to_string();
    root.create(&ordinary, 1, false).unwrap();
    assert!(
        root.mirror_writer(&ordinary)
            .unwrap()
            .positions("upstream", source, &[(0, 1)])
            .is_err()
    );

    // These producer IDs belong to Kafka. No local producer was initialized.
    let raw = |base: i64, value| {
        let mut data = record(value, 123456789, 77).to_vec();
        data[..8].copy_from_slice(&base.to_be_bytes());
        data[12..16].copy_from_slice(&7i32.to_be_bytes());
        Bytes::from(data)
    };
    let a = raw(53, 1);
    let b = raw(54, 2);
    let c = raw(55, 3);
    let other = raw(21, 4);
    assert!(
        worker
            .append(source, &[(0, 53, a.clone()), (0, 54, c.clone())])
            .is_err()
    );
    assert_eq!(root.end_offset(&name, 0), Ok(53));
    // Interleaving partitions keeps one object and distinct byte subranges.
    let first = [
        (0, 53, a.clone()),
        (1, 21, other.clone()),
        (0, 54, b.clone()),
    ];
    worker.append(source, &first).unwrap();
    let refs = root.db.visible_refs(&name, 0, 53, 4096).unwrap().batches;
    let second_partition = root.db.visible_refs(&name, 1, 21, 4096).unwrap().batches;
    assert_eq!(refs[0].key, second_partition[0].key);
    assert_eq!(second_partition[0].object_offset, a.len() as i64);
    assert_eq!(refs[0].key, refs[1].key);
    assert_eq!(refs[1].object_offset, (a.len() + other.len()) as i64);
    // An ordinary broker that was already running during migration has no
    // application-level mirror check. Its old-style manifest must also fail.
    let legacy = root.db.connection().unwrap().execute(
        "INSERT INTO kafka_diskless.batches
         (partition_id,base_offset,record_count,object_key,digest,size_bytes)
         SELECT partition_id,55,record_count,object_key,digest,size_bytes
         FROM kafka_diskless.batches WHERE object_key=$1 AND base_offset=53",
        &[&refs[0].key],
    );
    assert_eq!(
        legacy.unwrap_err().as_db_error().unwrap().message(),
        "writer does not own this root partition"
    );
    // A conflicting retry in either partition rolls back the entire pack.
    assert!(
        worker
            .append(
                source,
                &[
                    (1, 22, raw(22, 5)),
                    (0, 54, raw(54, 99)),
                    (0, 55, c.clone())
                ]
            )
            .is_err()
    );
    assert_eq!(root.end_offset(&name, 0), Ok(55));
    assert_eq!(root.end_offset(&name, 1), Ok(22));
    assert!(worker.append(source, &[(0, 56, raw(56, 4))]).is_err());
    let overlap = [(0, 54, b.clone()), (0, 55, c.clone())];
    worker.append(source, &overlap).unwrap();

    // Model a lost acknowledgement. A replacement worker locks the same topic,
    // reloads durable heads and can replay the pack without advancing them.
    drop(worker);
    let mut worker = root.mirror_writer(&name).unwrap();
    worker.append(source, &overlap).unwrap();
    let stored = root.db.visible_refs(&name, 0, 55, 4096).unwrap().batches;
    assert_eq!(stored[0].object_offset, b.len() as i64);
    assert_eq!(stored[0].digest, <[u8; 32]>::from(Sha256::digest(&c)));
    assert_eq!(
        worker.positions("upstream", source, &bounds).unwrap(),
        [56, 22]
    );
    assert!(
        worker
            .positions("upstream", source, &[(57, 90), (21, 22)])
            .is_err()
    );
    assert!(
        worker
            .positions("upstream", source, &[(53, 55), (21, 22)])
            .is_err()
    );
    assert_eq!(retain_partition(&url, ROOT, &name, 0, 56).unwrap(), 56);
    assert_eq!(
        worker.tail(0).unwrap(),
        Some((55, 7, Sha256::digest(&c).into()))
    );
}

#[test]
#[ignore = "requires disposable KAFKA_POSTGRES_URL and Azure Blob container"]
fn next_upload_overlaps_blocked_publication_and_preserves_sequence_order() {
    let _isolated = GC_TEST.lock().unwrap();
    let url = std::env::var("KAFKA_POSTGRES_URL").unwrap();
    let root = Diskless::open(ROOT).unwrap();
    let topic = Uuid::new_v4().to_string();
    root.create(&topic, 1, false).unwrap();
    // A fresh branch has an exclusive object prefix, even on a shared container.
    let branch = Uuid::new_v4().to_string();
    kafka_rust_core::branch::create_branch(&url, &branch, ROOT, &topic).unwrap();
    let store = Diskless::open(&branch).unwrap();
    let (pid, _) = store.init_producer().unwrap();
    let send = |seq| {
        store
            .submit(vec![(topic.clone(), 0, record(seq as u8, pid, seq))])
            .pop()
            .unwrap()
            .unwrap()
    };
    let mut observer = store.db.connection().unwrap();
    let mut lock = observer.transaction().unwrap();
    lock.query_one(
        "SELECT p.id FROM kafka_diskless.branch_partitions p
         JOIN kafka_diskless.branch_topics t ON p.topic_id=t.topic_id
         JOIN kafka_diskless.branches b ON b.cluster_id=t.cluster_id
         WHERE b.name=$1 FOR UPDATE OF p",
        &[&branch],
    )
    .unwrap();
    let first = send(0);
    let deadline = Instant::now() + Duration::from_secs(15);
    while !lock.query_one(
        "SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
        &[],
    ).unwrap().get::<_, bool>(0) {
        assert!(Instant::now() < deadline, "first publisher did not wait on the head");
        thread::sleep(Duration::from_millis(10));
    }
    let second = send(1);
    loop {
        let mut count = 0;
        store
            .blobs
            .visit_prefix(store.cluster_id(), |_| {
                count += 1;
                Ok(())
            })
            .unwrap();
        if count == 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "second upload did not finish while the first publication was blocked"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(store.end_offset(&topic, 0), Ok(0));
    lock.commit().unwrap();
    assert_eq!((first.wait(), second.wait()), (Ok(0), Ok(1)));
    assert_eq!(store.end_offset(&topic, 0), Ok(2));
}

#[test]
fn adjacent_cold_batches_share_a_get_and_validate_individual_digests() {
    let batch = record(1, 0, 0);
    let size = batch.len();
    let refs: Vec<_> = (0..6)
        .map(|i| Stored {
            base: i,
            key: if i == 5 { "second" } else { "first" }.into(),
            object_offset: [0, 1, 2, 3, 5, 0][i as usize] * size as i64,
            digest: Sha256::digest(&batch).into(),
            size: size as i32,
        })
        .collect();
    let cached = |key: &str, start: u64, _| key == "first" && start == 2 * size as u64;
    let groups = batch_ranges(&refs, cached).unwrap();
    let mut reads = Vec::new();
    let mut records = Vec::new();
    for group in groups {
        let items = group.batches;
        let range = group.bytes;
        let key = items[0].key.as_str();
        let offset = range.start / size as u64;
        let count = (range.end - range.start) / size as u64;
        if !cached(key, range.start, range.end - range.start) {
            reads.push((key, offset, count));
        }
        append_batches(&mut records, items, &batch.repeat(count as usize)).unwrap();
    }
    assert_eq!(
        reads,
        [
            ("first", 0, 2),
            ("first", 3, 1),
            ("first", 5, 1),
            ("second", 0, 1)
        ]
    );
    for (i, bytes) in records.chunks_exact(size).enumerate() {
        assert_eq!(i64::from_be_bytes(bytes[..8].try_into().unwrap()), i as i64);
        assert_eq!(bytes[16..], batch[16..]);
    }
    let mut bad = refs;
    bad[1].digest[0] ^= 1;
    assert_eq!(
        append_batches(&mut Vec::new(), &bad[..2], &batch.repeat(2))
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidData
    );
}

#[test]
fn one_partition_response_bounds_ranges_and_keeps_whole_packed_batches() {
    // Two contiguous batches per object. A cold plan coalesces them and a
    // warm plan uses individual cache hits; both are bounded and ordered.
    let batches: Vec<_> = (0..(MAX_FETCH_RANGES * 2 + 3))
        .map(|i| Stored {
            base: i as i64,
            key: (i / 2).to_string(),
            object_offset: (i % 2) as i64 * 61,
            digest: [0; 32],
            size: 61,
        })
        .collect();
    for cached in [false, true] {
        let plan = batch_ranges(&batches, |_, _, _| cached).unwrap();
        assert_eq!(plan.len(), MAX_FETCH_RANGES);
        let count = plan.iter().map(|r| r.batches.len()).sum::<usize>();
        assert_eq!(
            count,
            if cached {
                MAX_FETCH_RANGES
            } else {
                2 * MAX_FETCH_RANGES
            }
        );
        assert_eq!(plan[0].batches[0].base, 0);
        let next = batch_ranges(&batches[count..], |_, _, _| cached).unwrap();
        assert_eq!(next[0].batches[0].base, count as i64);
    }
}
