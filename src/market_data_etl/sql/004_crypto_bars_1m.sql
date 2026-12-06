-- Closed 1-minute Binance spot bars (Milestone 2 work, started early).
-- Stream and REST gap-fill may write the same minute; ReplacingMergeTree keeps one.
CREATE TABLE IF NOT EXISTS crypto_bars_1m
(
    symbol                  LowCardinality(String),
    open_time               DateTime('UTC'),
    open                    Float64,
    high                    Float64,
    low                     Float64,
    close                   Float64,
    volume                  Float64,   -- base asset, e.g. BTC
    quote_volume            Float64,   -- quote asset, e.g. USDT
    trade_count             UInt32,
    taker_buy_volume        Float64,   -- buy-side pressure without storing every trade
    taker_buy_quote_volume  Float64,
    ingested_at             DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(open_time)
ORDER BY (symbol, open_time)
