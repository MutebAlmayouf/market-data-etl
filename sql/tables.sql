CREATE TABLE IF NOT EXISTS market_data.crypto_trades
(
    symbol          LowCardinality(String),
    trade_id        UInt64,
    trade_time      DateTime64(3, 'UTC'),
    price           Float64,
    quantity        Float64,
    is_buyer_maker  Bool,
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(trade_time)
ORDER BY (symbol, trade_time, trade_id);