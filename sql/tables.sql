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

CREATE TABLE IF NOT EXISTS market_data.crypto_bars_1m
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
ORDER BY (symbol, open_time);
