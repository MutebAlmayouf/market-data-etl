-- Binance's own daily bars for every USDT spot pair ever listed, delisted ones included.
-- Small (~1 row per symbol per day). Used to rank coins by volume at a past date
-- (point-in-time universe), so research isn't limited to coins that survived until today.
CREATE TABLE IF NOT EXISTS crypto_bars_1d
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
    taker_buy_volume        Float64,
    taker_buy_quote_volume  Float64,
    ingested_at             DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYear(open_time)
ORDER BY (symbol, open_time)
