-- CDC Load (Change Data Capture) for renewals
-- Purpose: Incremental load with SCD Type 2 pattern
-- Pattern: Expire changed records → Insert new versions → Insert net-new records

-- Step 1: Expire changed records
-- Mark old versions as not current and set end date
ALTER TABLE data_model.renewals UPDATE
    etl_end_date = today() - 1,
    etl_current_ind = 'N',
    etl_timestamp = now()
WHERE order_id IN (
    SELECT order_id FROM temp.renewals
)
AND etl_current_ind = 'Y'
AND cityHash64(status, subscription_type) != (
    SELECT cityHash64(status, subscription_type)
    FROM temp.renewals t
    WHERE t.order_id = data_model.renewals.order_id
    LIMIT 1
);

-- Step 2: Insert new versions of changed records
INSERT INTO data_model.renewals
SELECT * FROM temp.renewals
WHERE order_id IN (
    SELECT order_id
    FROM data_model.renewals
    WHERE etl_current_ind = 'N'
    AND order_id IN (SELECT order_id FROM temp.renewals)
);

-- Step 3: Insert completely new records (not in data warehouse at all)
INSERT INTO data_model.renewals
SELECT t.*
FROM temp.renewals t
LEFT JOIN data_model.renewals d ON t.order_id = d.order_id
WHERE d.order_id IS NULL;

-- Note: This SCD Type 2 approach maintains history
-- For latest records only, filter: WHERE etl_current_ind = 'Y'
-- For history: query all records for an order_id
