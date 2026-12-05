//! Process counters are enabled only when a broker exposes a scrape listener.
use crate::catalog_db::CatalogActivity;
use prometheus::{
    Encoder, Histogram, HistogramOpts, HistogramTimer, HistogramVec, IntCounter, IntCounterVec,
    Opts, Registry, TextEncoder,
};
use std::io::{self, Write};
use std::sync::OnceLock;

static METRICS: OnceLock<Metrics> = OnceLock::new();

#[derive(Clone, Copy)]
pub enum Operation {
    Produce,
    Fetch,
    BlobPut,
    BlobReadRange,
    PgPublish,
    PgFetchRefs,
    PgEndOffset,
}

struct Metrics {
    registry: Registry,
    // Indexed by Operation, in declaration order. The series are bound once at
    // startup, so requests never allocate labels or acquire a registry lock.
    operations: [(Histogram, Option<IntCounter>); 7],
}

impl Operation {
    #[must_use]
    pub fn start(self) -> Option<HistogramTimer> {
        let (latency, count) = &METRICS.get()?.operations[self as usize];
        if let Some(count) = count {
            count.inc();
        }
        Some(latency.start_timer())
    }
}

impl Metrics {
    fn new() -> Self {
        let registry = Registry::new();
        let counter = IntCounterVec::new(
            Opts::new(
                "kbr_kafka_requests_total",
                "Supported Kafka Produce and Fetch requests dispatched.",
            ),
            &["api"],
        )
        .unwrap();
        registry.register(Box::new(counter.clone())).unwrap();
        let histogram = |name, help, label| {
            let options = HistogramOpts::new(name, help).buckets(vec![
                0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10.,
                30.,
            ]);
            let family = HistogramVec::new(options, &[label]).unwrap();
            registry.register(Box::new(family.clone())).unwrap();
            family
        };
        let kafka = histogram(
            "kbr_kafka_request_duration_seconds",
            "Kafka request handling duration in seconds.",
            "api",
        );
        let blob = histogram(
            "kbr_blob_operation_duration_seconds",
            "Broker Blob payload operation duration in seconds.",
            "operation",
        );
        let pg = histogram(
            "kbr_postgres_operation_duration_seconds",
            "Broker PostgreSQL catalog operation duration in seconds.",
            "operation",
        );
        let request = |api| {
            (
                kafka.with_label_values(&[api]),
                Some(counter.with_label_values(&[api])),
            )
        };
        Self {
            registry,
            operations: [
                request("produce"),
                request("fetch"),
                (blob.with_label_values(&["put"]), None),
                (blob.with_label_values(&["get_range"]), None),
                (pg.with_label_values(&["publish"]), None),
                (pg.with_label_values(&["fetch_refs"]), None),
                (pg.with_label_values(&["end_offset"]), None),
            ],
        }
    }
}

pub fn enable() {
    METRICS.get_or_init(Metrics::new);
}

pub fn render(activity: Option<CatalogActivity>) -> io::Result<Vec<u8>> {
    let metrics = METRICS
        .get()
        .ok_or_else(|| io::Error::other("metrics are disabled"))?;
    let mut body = Vec::new();
    TextEncoder::new()
        .encode(&metrics.registry.gather(), &mut body)
        .map_err(io::Error::other)?;
    if let Some(a) = activity {
        // These counters are shared by all processes using this catalog. Read
        // absolute values from one PostgreSQL snapshot on each successful scrape.
        for (name, help, value) in [
            (
                "kbr_catalog_forks_total",
                "Committed branch creations.",
                a.forks,
            ),
            (
                "kbr_catalog_branch_deletes_total",
                "Committed branch deletions.",
                a.branch_deletes,
            ),
            (
                "kbr_catalog_gc_runs_total",
                "Completed garbage collection sweeps.",
                a.gc_runs,
            ),
            (
                "kbr_catalog_gc_objects_deleted_total",
                "Confirmed Blob deletions in completed garbage collection sweeps.",
                a.gc_objects,
            ),
        ] {
            writeln!(
                body,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}"
            )?;
        }
    }
    Ok(body)
}
