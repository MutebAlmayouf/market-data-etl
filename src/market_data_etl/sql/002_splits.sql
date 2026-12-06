-- Stock splits, used to build split-adjusted prices.
-- A 2-for-1 split has split_from = 1, split_to = 2.
CREATE TABLE IF NOT EXISTS splits
(
    market          LowCardinality(String),
    symbol          LowCardinality(String),
    execution_date  Date,                   -- first session that trades at the new price
    split_from      Float64,
    split_to        Float64,
    source          LowCardinality(String),
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (market, symbol, execution_date)
