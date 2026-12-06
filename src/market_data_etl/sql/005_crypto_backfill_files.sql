-- Bulk files from data.binance.vision already loaded into crypto_bars_1m.
-- backfill-crypto skips these, so an interrupted backfill resumes instead of restarting.
CREATE TABLE IF NOT EXISTS crypto_backfill_files
(
    symbol      LowCardinality(String),
    file_name   String,                    -- e.g. BTCUSDT-1m-2017-08.zip
    checksum    String,                    -- SHA-256 published next to the file
    rows        UInt32,
    loaded_at   DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(loaded_at)
ORDER BY (symbol, file_name)
