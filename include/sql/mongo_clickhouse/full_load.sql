-- Full Load to data_model.renewals
-- Purpose: Complete reload of target table
-- Pattern: Truncate target, then insert all temp data
-- ReplacingMergeTree will handle deduplication automatically

-- Truncate target table
TRUNCATE TABLE data_model.renewals;

-- Insert all records from temp table
INSERT INTO data_model.renewals
SELECT * FROM temp.renewals;

-- Note: Query with FINAL for deduplicated results
-- SELECT * FROM data_model.renewals FINAL;
