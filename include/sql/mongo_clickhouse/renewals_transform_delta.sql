-- Delta Load Transform for renewals
-- Purpose: Transform staging data for incremental load with change detection
-- Pattern: Insert new records + changed records (detected via hash comparison)

-- Truncate temp table
TRUNCATE TABLE temp.renewals;

-- Step 1: Insert new records (not in data warehouse)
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
    cityHash64(s._id, toString(now())) as etl_key,
    s.orderId as order_id,
    s.status,
    s.userId as user_id,
    s.subsId as subscription_id,
    s.subscriptionType as subscription_type,
    s.createdAt as created_at,
    s.updatedAt as updated_at,
    today() as etl_start_date,
    toDate('9999-12-31') as etl_end_date,
    'Y' as etl_current_ind,
    now() as etl_timestamp
FROM staging.renewals s
LEFT JOIN data_model.renewals d
    ON s.orderId = d.order_id AND d.etl_current_ind = 'Y'
WHERE d.order_id IS NULL;

-- Step 2: Insert changed records (detect via hash comparison of business attributes)
-- Hash comparison: status, subscription_type (add more fields as needed)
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
    cityHash64(s.orderId, toString(now())) as etl_key,
    s.orderId as order_id,
    s.status,
    s.userId as user_id,
    s.subsId as subscription_id,
    s.subscriptionType as subscription_type,
    s.createdAt as created_at,
    s.updatedAt as updated_at,
    today() as etl_start_date,
    toDate('9999-12-31') as etl_end_date,
    'Y' as etl_current_ind,
    now() as etl_timestamp
FROM staging.renewals s
INNER JOIN data_model.renewals d
    ON s.orderId = d.order_id AND d.etl_current_ind = 'Y'
WHERE cityHash64(s.status, s.subscriptionType) !=
      cityHash64(d.status, d.subscription_type);
