-- Starts at upgrade. Operations completed before counters existed cannot be reconstructed.
CREATE TABLE kafka_diskless.catalog_activity (
    singleton boolean PRIMARY KEY CHECK (singleton),
    forks bigint NOT NULL DEFAULT 0,
    branch_deletes bigint NOT NULL DEFAULT 0,
    gc_runs bigint NOT NULL DEFAULT 0,
    gc_objects bigint NOT NULL DEFAULT 0
);
INSERT INTO kafka_diskless.catalog_activity (singleton) VALUES (true);
