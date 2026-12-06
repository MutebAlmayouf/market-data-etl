-- One row per symbol per trading day, as the source sent it: NOT adjusted for splits.
-- Adjusted prices come from a view over this table and `splits`.
-- Re-loading a day is safe: ReplacingMergeTree keeps the newest row per key (read with FINAL).
CREATE TABLE IF NOT EXISTS bars_daily
(
    market        LowCardinality(String),   -- 'us' now; 'tasi' later
    symbol        LowCardinality(String),
    trade_date    Date,                     -- exchange-local session date
    open          Float64,
    high          Float64,
    low           Float64,
    close         Float64,
    volume        Float64,
    vwap          Nullable(Float64),        -- not every source or symbol has it
    trade_count   Nullable(UInt32),
    source        LowCardinality(String),   -- e.g. 'massive'
    ingested_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(trade_date)
ORDER BY (market, symbol, trade_date)
