-- ClickHouse DDL for MongoDB → ClickHouse ETL Pipeline
-- Collection: renewals
-- Run this manually or via initialization task


-- Staging table (raw MongoDB data)
-- Purpose: Temporary storage for extracted MongoDB documents
CREATE TABLE IF NOT EXISTS staging.renewals (
    _id String,                  -- MongoDB _id as String (ISODate → String)
    orderId String,
    status String,
    userId String,
    subsId String,
    subscriptionType String,
    createdAt DateTime,
    updatedAt DateTime
) ENGINE = MergeTree()
ORDER BY (updatedAt, orderId)
PARTITION BY toYYYYMM(updatedAt)
SETTINGS index_granularity = 8192;

-- Temp table (transformed with ETL metadata)
-- Purpose: Staging area for data with ETL metadata before final load
CREATE TABLE IF NOT EXISTS temp.renewals (
    etl_key UInt64,              -- Unique key: cityHash64(_id, now())
    order_id String,
    status String,
    user_id String,
    subscription_id String,
    subscription_type String,
    created_at DateTime,
    updated_at DateTime,
    etl_start_date Date,
    etl_end_date Date,
    etl_current_ind String,
    etl_timestamp DateTime
) ENGINE = MergeTree()
ORDER BY (order_id, etl_timestamp)
PARTITION BY toYYYYMM(updated_at)
SETTINGS index_granularity = 8192;

-- Data model table (ReplacingMergeTree for deduplication)
-- Purpose: Final analytical table with automatic deduplication
-- ReplacingMergeTree: Latest etl_timestamp wins on merge
CREATE TABLE IF NOT EXISTS data_model.renewals (
    etl_key UInt64,
    order_id String,
    status String,
    user_id String,
    subscription_id String,
    subscription_type String,
    created_at DateTime,
    updated_at DateTime,
    etl_start_date Date,
    etl_end_date Date,
    etl_current_ind String,
    etl_timestamp DateTime       -- Version column for ReplacingMergeTree
) ENGINE = ReplacingMergeTree(etl_timestamp)
ORDER BY (order_id, updated_at)
PARTITION BY toYYYYMM(updated_at)
SETTINGS index_granularity = 8192;

-- Query deduplicated data using FINAL keyword:
-- SELECT * FROM data_model.renewals FINAL WHERE order_id = 'xxx';
