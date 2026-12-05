#[path = "diskless/blob.rs"]
pub mod blob;
pub mod branch;
mod catalog_tls;
pub mod lifecycle;
pub mod metrics;

/// Included verbatim in the installed broker and management CLI.
pub const LICENSE_TEXT: &str = include_str!("../LICENSE");

/// Connection settings shared by the broker and the metadata-only branch client.
pub mod catalog_db {
    use postgres::{Client, Transaction};
    use std::io;
    use uuid::Uuid;

    pub use crate::catalog_tls::Config;

    // PostgreSQL error details (including a DSN or query parameters) can contain secrets.
    pub fn database_error(err: postgres::Error) -> io::Error {
        let code = err.code().map_or("unavailable", |state| state.code());
        let kind = if code.starts_with("28") || code == "42501" {
            io::ErrorKind::PermissionDenied
        } else if err.is_closed()
            || code.starts_with("08")
            || code.starts_with("40")
            || matches!(
                code,
                "55P03" | "57014" | "57P01" | "57P02" | "57P03" | "53300"
            )
        {
            io::ErrorKind::WouldBlock
        } else if let Some(cause) =
            std::error::Error::source(&err).and_then(|e| e.downcast_ref::<io::Error>())
        {
            cause.kind()
        } else {
            io::ErrorKind::Other
        };
        io::Error::new(kind, format!("diskless PostgreSQL error ({code})"))
    }

    pub fn config(url: &str) -> io::Result<Config> {
        crate::catalog_tls::parse(url)
    }

    pub fn connect(config: &Config) -> io::Result<Client> {
        let mut client = crate::catalog_tls::connect(config)?;
        client
            .batch_execute(
                "SET search_path TO pg_catalog;
                 SET synchronous_commit TO on;
                 SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED",
            )
            .map_err(database_error)?;
        Ok(client)
    }

    /// Durable catalog-wide activity since the metrics migration.
    #[derive(Default, PartialEq, Debug)]
    pub struct CatalogActivity {
        pub forks: i64,
        pub branch_deletes: i64,
        pub gc_runs: i64,
        pub gc_objects: i64,
    }

    // Versions 1–5 predate the migration ledger. Adopt that layout once, then
    // advance one immutable, ordered list in the same transaction as the DDL.
    const MIGRATIONS: &[&str] = &[
        include_str!("diskless/schema.sql"),
        include_str!("diskless/history.sql"),
        include_str!("diskless/branch_topics.sql"),
        include_str!("diskless/partitions.sql"),
        include_str!("diskless/groups.sql"),
        include_str!("diskless/timestamps.sql"),
        include_str!("diskless/objects.sql"),
        include_str!("diskless/notifications.sql"),
        include_str!("diskless/offset_metadata.sql"),
        include_str!("diskless/notify_heads.sql"),
        include_str!("diskless/mirror.sql"),
        include_str!("diskless/activity.sql"),
    ];
    #[cfg(test)]
    #[test]
    #[ignore = "requires an empty PostgreSQL test database"]
    fn upgrades_preview_catalog_with_existing_manifest() {
        let url = std::env::var("KAFKA_DISKLESS_TEST_DATABASE_URL").unwrap();
        let mut client = connect(&config(&url).unwrap()).unwrap();
        let mut tx = client.transaction().unwrap();
        assert!(
            tx.query_one("SELECT to_regnamespace('kafka_diskless') IS NULL", &[])
                .unwrap()
                .get::<_, bool>(0)
        );
        for ddl in &MIGRATIONS[..10] {
            tx.batch_execute(ddl).unwrap();
        }
        tx.batch_execute("CREATE TABLE kafka_diskless.schema_version (
                singleton boolean PRIMARY KEY CHECK (singleton), version integer NOT NULL);
            INSERT INTO kafka_diskless.schema_version VALUES (true,10);
            INSERT INTO kafka_diskless.cluster VALUES (true,1,gen_random_uuid(),'upgrade-test');
            INSERT INTO kafka_diskless.topics(id,name) VALUES (gen_random_uuid(),'orders');
            INSERT INTO kafka_diskless.root_partitions(id,topic_id,partition_index,next_offset)
                SELECT gen_random_uuid(),id,0,1 FROM kafka_diskless.topics;
            INSERT INTO kafka_diskless.batches(partition_id,base_offset,record_count,object_key,digest,size_bytes)
                SELECT id,0,1,'existing-payload',decode(repeat('ab',32),'hex'),64 FROM kafka_diskless.root_partitions;").unwrap();
        let notify_sql =
            "SELECT pg_get_functiondef('kafka_diskless.notify_fetchers()'::regprocedure)";
        let before: String = tx.query_one(notify_sql, &[]).unwrap().get(0);
        prepare_schema(&mut tx).unwrap();
        assert!(schema_current(&mut tx).unwrap());
        let counters = tx.query_one(
            "SELECT forks,branch_deletes,gc_runs,gc_objects FROM kafka_diskless.catalog_activity WHERE singleton",
            &[],
        ).unwrap();
        assert!((0..4).all(|column| counters.get::<_, i64>(column) == 0));
        assert_eq!(
            tx.query_one(notify_sql, &[]).unwrap().get::<_, String>(0),
            before
        );
        let row = tx
            .query_one(
                "SELECT p.next_offset,b.object_key FROM kafka_diskless.topics t
            JOIN kafka_diskless.root_partitions p ON p.topic_id=t.id
            JOIN kafka_diskless.batches b ON b.partition_id=p.id
            WHERE t.name='orders' AND t.source_topic_id IS NULL AND t.source_cluster_id IS NULL
                AND b.source_leader_epoch IS NULL AND b.base_offset=0",
                &[],
            )
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), 1);
        assert_eq!(row.get::<_, &str>(1), "existing-payload");
        tx.rollback().unwrap();
    }

    fn recorded_version(tx: &mut Transaction<'_>) -> io::Result<Option<i32>> {
        let present: bool = tx
            .query_one(
                "SELECT to_regclass('kafka_diskless.schema_version') IS NOT NULL",
                &[],
            )
            .map_err(database_error)?
            .get(0);
        if !present {
            return Ok(None);
        }
        let version: i32 = tx
            .query_one(
                "SELECT version FROM kafka_diskless.schema_version WHERE singleton",
                &[],
            )
            .map_err(database_error)?
            .get(0);
        if !(0..=MIGRATIONS.len() as i32).contains(&version) {
            return Err(io::Error::other("unsupported diskless schema version"));
        }
        Ok(Some(version))
    }
    pub fn schema_current(tx: &mut Transaction<'_>) -> io::Result<bool> {
        Ok(recorded_version(tx)? == Some(MIGRATIONS.len() as i32))
    }
    pub fn prepare_schema(tx: &mut Transaction<'_>) -> io::Result<()> {
        tx.batch_execute("SELECT pg_advisory_xact_lock(1801545313, 1)")
            .map_err(database_error)?;
        let version = match recorded_version(tx)? {
            Some(version) => version,
            None => {
                let version: i32 = tx
                    .query_one(
                        "SELECT CASE
                    WHEN to_regclass('kafka_diskless.group_offsets') IS NOT NULL THEN 5
                    WHEN to_regclass('kafka_diskless.root_partitions') IS NOT NULL THEN 4
                    WHEN to_regclass('kafka_diskless.branch_topics') IS NOT NULL THEN 3
                    WHEN to_regclass('kafka_diskless.root_checkpoints') IS NOT NULL THEN 2
                    ELSE 0 END",
                        &[],
                    )
                    .map_err(database_error)?
                    .get(0);
                tx.batch_execute("CREATE SCHEMA IF NOT EXISTS kafka_diskless;
                    CREATE TABLE kafka_diskless.schema_version (singleton boolean PRIMARY KEY CHECK (singleton), version integer NOT NULL)").map_err(database_error)?;
                tx.execute(
                    "INSERT INTO kafka_diskless.schema_version VALUES (true,$1)",
                    &[&version],
                )
                .map_err(database_error)?;
                version
            }
        };
        for (index, ddl) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            tx.batch_execute(ddl).map_err(database_error)?;
            tx.execute(
                "UPDATE kafka_diskless.schema_version SET version=$1 WHERE singleton",
                &[&(index as i32 + 1)],
            )
            .map_err(database_error)?;
        }
        Ok(())
    }

    /// Persist actual commit timestamps promptly. This separate transaction is
    /// intentionally replayable after loss of the writer or its connection.
    pub fn seal_root(client: &mut Client, partition: Uuid) -> Result<(), postgres::Error> {
        seal_roots(client, std::slice::from_ref(&partition))
    }

    pub fn seal_roots(client: &mut Client, partitions: &[Uuid]) -> Result<(), postgres::Error> {
        // Match the lock order of forks that span these partitions.
        client.query(
            "SELECT kafka_diskless.seal_root_checkpoints(id, false)
             FROM (SELECT id FROM unnest($1::uuid[]) AS parts(id) ORDER BY id) AS ordered",
            &[&partitions],
        )?;
        Ok(())
    }

    pub fn recover_root_history(client: &mut Client) -> io::Result<()> {
        let rows = client
            .query(
                "SELECT DISTINCT partition_id FROM kafka_diskless.root_checkpoints
             WHERE publication_xid IS NOT NULL AND current_setting('track_commit_timestamp') = 'on'
             UNION
             SELECT c.partition_id FROM kafka_diskless.root_checkpoints c JOIN kafka_diskless.root_partitions p
               ON (p.id, p.next_offset) = (c.partition_id, c.end_offset)
             WHERE c.publication_xid IS NULL AND c.committed_at IS NULL
               AND current_setting('track_commit_timestamp') = 'on'",
                &[],
            )
            .map_err(database_error)?;
        for row in rows {
            let partition: Uuid = row.get(0);
            let rebased: bool = client
                .query_one(
                    "SELECT kafka_diskless.seal_root_checkpoints($1, true)",
                    &[&partition],
                )
                .map_err(database_error)?
                .get(0);
            if rebased {
                seal_root(client, partition).map_err(database_error)?;
            }
        }
        Ok(())
    }
}
