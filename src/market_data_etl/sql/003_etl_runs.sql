-- One row per finished pipeline run: what ran, for which session, and how it ended.
-- Health checks and "skip if already loaded" read this table.
CREATE TABLE IF NOT EXISTS etl_runs
(
    run_id        UUID,
    pipeline      LowCardinality(String),   -- e.g. 'bars_daily', 'splits'
    market        LowCardinality(String),
    session_date  Nullable(Date),           -- null for runs not tied to one session
    status        LowCardinality(String),   -- 'succeeded', 'failed', 'skipped'
    rows_loaded   UInt64,
    message       String,                   -- error or quality summary; never secrets
    started_at    DateTime64(3, 'UTC'),
    finished_at   DateTime64(3, 'UTC')
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(started_at)
ORDER BY (pipeline, market, started_at)
