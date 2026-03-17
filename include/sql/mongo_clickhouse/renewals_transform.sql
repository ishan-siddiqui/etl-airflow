-- Full Load Transform for renewals
-- Purpose: Transform staging data and add ETL metadata for full load
-- Pattern: Truncate temp table, then insert all staging data with metadata

-- Truncate temp table
TRUNCATE TABLE temp.renewals;

-- Transform and add ETL metadata
INSERT INTO temp.renewals (
    etl_key,
    order_id,
    status,
    user_id,
    subscription_id,
    subscription_type,
    created_at,
    updated_at,
    etl_start_date,
    etl_end_date,
    etl_current_ind,
    etl_timestamp
)
SELECT
    cityHash64(_id, toString(now())) as etl_key,
    orderId as order_id,
    status,
    userId as user_id,
    subsId as subscription_id,
    subscriptionType as subscription_type,
    createdAt as created_at,
    updatedAt as updated_at,
    today() as etl_start_date,
    toDate('9999-12-31') as etl_end_date,
    'Y' as etl_current_ind,
    now() as etl_timestamp
FROM staging.renewals;
