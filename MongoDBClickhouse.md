# MongoDB → ClickHouse ETL Pipeline Implementation Plan

## Context

**Objective:** Build production-ready ETL pipeline moving data from MongoDB (document store) to ClickHouse (columnar OLAP) following established patterns from `etl_db_to_db.py`.

**Challenge:** Document-to-relational impedance mismatch requires explicit transformation layer. MongoDB stores unstructured nested documents with arrays; ClickHouse requires flat columnar schema.

**POC Scope:**
- **Database:** `changejar`
- **Collection:** `renewals` (single collection to validate pattern before scaling)

**Why This Matters:**
- MongoDB = operational transactional data (flexible schema)
- ClickHouse = analytical queries (columnar compression, fast aggregations)
- ETL bridges operational → analytical divide

---

## Architecture Overview

### Data Flow Pattern (4 Phases)

```
MongoDB Collection (documents)
    ↓ Phase 1: EXTRACT
Python Objects (aggregation pipeline flattens nested docs)
    ↓ Phase 2: STAGE
ClickHouse Staging Table (MergeTree, raw data)
    ↓ Phase 3: TRANSFORM
ClickHouse Temp Table (denormalized with ETL metadata)
    ↓ Phase 4: LOAD
ClickHouse Data Model (ReplacingMergeTree, deduplicated)
```

**Key Differences from PostgreSQL→Snowflake:**
- MongoDB aggregation pipelines do server-side flattening
- Parquet intermediate format (not CSV) for columnar efficiency
- ReplacingMergeTree (ClickHouse-native deduplication) instead of SCD Type 2
- No S3 staging layer (ClickHouse handles batch inserts efficiently)

---

## Schema Design

### Source: MongoDB Document Structure

**Collection:** `changejar.renewals`

```json
{
  "_id": ISODate("2025-04-03T13:00:49.164Z"),
  "orderId": "testingUserFailure_726adbc5-dfa4-4872-a22e-c52drf9eoiput5",
  "status": "FAILURE",
  "userId": "6704a951d7a25870f0845346",
  "subsId": "b75df592-43d5-4c03-815d-be5d93fc6be1",
  "subscriptionType": "DAILY_SAVINGS",
  "createdAt": ISODate("2025-03-21T19:31:34.000Z"),
  "updatedAt": ISODate("2025-03-21T19:31:34.000Z")
}
```

**Note:** `_id` field is ISODate (timestamp), not ObjectId. Will convert to String for ClickHouse.

### Target: ClickHouse Schema

**Staging Table (`staging.renewals`):**
```sql
CREATE TABLE staging.renewals (
    _id String,                  -- ISODate→String (convert timestamp to string)
    orderId String,
    status String,
    userId String,
    subsId String,
    subscriptionType String,
    createdAt DateTime,
    updatedAt DateTime
) ENGINE = MergeTree()
ORDER BY (updatedAt, orderId)
PARTITION BY toYYYYMM(updatedAt);
```

**Data Model Table (`data_model.renewals`):**
```sql
CREATE TABLE data_model.renewals (
    etl_key UInt64,              -- cityHash64(_id, now())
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
    etl_timestamp DateTime       -- Version column
) ENGINE = ReplacingMergeTree(etl_timestamp)
ORDER BY (order_id, updated_at)
PARTITION BY toYYYYMM(updated_at);
```

**Key Design Decisions:**
- **ReplacingMergeTree:** Automatic deduplication on `order_id` (latest `etl_timestamp` wins)
- **Partitioning:** Monthly by `updated_at` (efficient pruning, old partition drops)
- **Order By:** `(order_id, updated_at)` optimizes primary key lookups + time-range scans
- **No S3:** Direct batch inserts (ClickHouse native protocol handles efficiently)

---

## Implementation Plan

### Phase 1: Configuration & Dependencies

#### 1.1 Update requirements.txt

Add ClickHouse and data processing libraries:

```python
# Existing providers...
apache-airflow-providers-mongo>=5.3.0

# NEW: ClickHouse connectivity
clickhouse-driver>=0.2.7         # Native TCP protocol (better performance)
airflow-clickhouse-plugin>=0.10.0  # Airflow operators/hooks

# NEW: Data processing
pandas>=2.0.0                    # DataFrame operations
pyarrow>=14.0.0                  # Parquet format (columnar)
python-dateutil>=2.8.0           # Datetime parsing
```

**Why clickhouse-driver over HTTP API:**
- Native TCP protocol = compact binary format
- Faster LZ4 compression vs HTTP gzip
- 10-30% better throughput for bulk inserts
- Standard for ETL workloads

#### 1.2 Create Airflow Connections

**MongoDB Connection:**
```
Connection ID: mongodb
Type: MongoDB
Host: <mongo-host>
Port: 27017
Schema: changejar
Login: <username>
Password: <password>
Extra: {"srv": false}
```

**ClickHouse Connection:**
```
Connection ID: clickhouse
Type: Generic (or use clickhouse-driver custom type)
Host: <clickhouse-host>
Port: 9000
Schema: analytics
Login: default
Password: <password>
Extra: {"secure": false, "compression": "lz4"}
```

#### 1.3 Create Airflow Variable

**Configuration Variable:**
```json
Variable Name: mongo_clickhouse_config
Value:
{
  "load_type": "full",
  "collections": ["renewals"],
  "batch_size": 50000,
  "mongodb_database": "changejar",
  "clickhouse_database": "analytics"
}
```

**Watermark Variables (auto-created by pipeline):**
- `renewals_max_timestamp` → "2025-03-21T19:31:34.000Z"

---

### Phase 2: ClickHouse DDL Setup

#### 2.1 Create File: `include/sql/mongo_clickhouse/create_tables.sql`

```sql
-- Create databases
CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS temp;
CREATE DATABASE IF NOT EXISTS data_model;

-- Staging table (raw MongoDB data)
CREATE TABLE IF NOT EXISTS staging.renewals (
    _id String,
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
CREATE TABLE IF NOT EXISTS temp.renewals (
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
    etl_timestamp DateTime
) ENGINE = MergeTree()
ORDER BY (order_id, etl_timestamp)
PARTITION BY toYYYYMM(updated_at)
SETTINGS index_granularity = 8192;

-- Data model table (ReplacingMergeTree for deduplication)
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
    etl_timestamp DateTime
) ENGINE = ReplacingMergeTree(etl_timestamp)
ORDER BY (order_id, updated_at)
PARTITION BY toYYYYMM(updated_at)
SETTINGS index_granularity = 8192;
```

**Run once manually or via initialization task.**

---

### Phase 3: DAG Implementation

#### 3.1 Create File: `dags/mongo_to_clickhouse.py`

**Structure Overview:**
```python
import os
import logging
from datetime import datetime
import pandas as pd

from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.mongo.hooks.mongo import MongoHook
from clickhouse_driver import Client

source_collections = ['renewals']

with DAG(
    'mongo_to_clickhouse',
    start_date=datetime(2025, 1, 1),
    schedule='@daily',
    catchup=False,
    tags=['etl', 'mongodb', 'clickhouse', 'production'],
    default_args={'retries': 2},
    template_searchpath=os.path.join(os.getcwd(), 'include', 'sql', 'mongo_clickhouse')
) as dag:

    # Tasks defined below...
```

#### 3.2 Configuration Task

```python
@task(multiple_outputs=True)
def get_dag_config(**context):
    """Fetch and validate runtime configuration"""
    config = Variable.get(
        'mongo_clickhouse_config',
        deserialize_json=True,
        default_var={}
    )

    load_type = config.get('load_type')

    # Safety: prevent scheduled full loads
    if context['dag_run'].run_type == "scheduled" and load_type == 'full':
        raise ValueError(
            "Full load cannot be scheduled! "
            "Must be manually triggered. Aborting..."
        )

    # Validate load type
    if load_type not in ['full', 'delta']:
        raise ValueError(
            f"Invalid load_type: {load_type}. "
            "Must be 'full' or 'delta'."
        )

    logging.info(f"Configuration: {config}")

    return config

config = get_dag_config()
```

#### 3.3 Extract Task (MongoDB → Parquet)

```python
@task(task_id=f'{collection}_extract')
def extract_mongo(collection: str, config: dict):
    """
    Extract from MongoDB using aggregation pipeline
    Output: Parquet file in include/data/{collection}.parquet
    """
    mongo_hook = MongoHook(mongo_conn_id='mongodb')

    mongo_collection = mongo_hook.get_collection(
        collection_name=collection,
        mongo_db=config['mongodb_database']
    )

    # Build query filter
    if config['load_type'] == 'full':
        query_filter = {}
        logging.info(f"Full load: extracting all documents from {collection}")
    else:
        # Delta load - use watermark
        max_timestamp = Variable.get(f'{collection}_max_timestamp')
        if not max_timestamp:
            raise ValueError(
                f"Watermark not found for {collection}! "
                "Run full load first. Aborting..."
            )

        from dateutil import parser
        watermark_dt = parser.parse(max_timestamp)
        query_filter = {"updatedAt": {"$gt": watermark_dt}}
        logging.info(f"Delta load from {max_timestamp}")

    # Aggregation pipeline (server-side transformation)
    pipeline = [
        {"$match": query_filter},
        {"$project": {
            "_id": {"$toString": "$_id"},  # ObjectId→String
            "orderId": 1,
            "status": 1,
            "userId": 1,
            "subsId": 1,
            "subscriptionType": 1,
            "createdAt": 1,
            "updatedAt": 1
        }},
        {"$sort": {"updatedAt": 1}}  # Ascending for watermark tracking
    ]

    documents = list(mongo_collection.aggregate(pipeline))

    logging.info(f"Extracted {len(documents)} documents")

    if not documents:
        logging.warning(f"No documents extracted from {collection}")
        return 0

    # Convert to DataFrame
    df = pd.DataFrame(documents)

    # Type conversions
    df['createdAt'] = pd.to_datetime(df['createdAt'])
    df['updatedAt'] = pd.to_datetime(df['updatedAt'])

    # Handle nulls
    df['subsId'] = df['subsId'].fillna('')
    df['subscriptionType'] = df['subscriptionType'].fillna('UNKNOWN')

    # Save as Parquet (columnar format)
    output_file = os.path.join(
        os.getcwd(), 'include', 'data', f'{collection}.parquet'
    )
    df.to_parquet(output_file, index=False, engine='pyarrow', compression='snappy')

    logging.info(f"Saved {len(df)} rows to {output_file}")

    return len(documents)
```

**Key Points:**
- Aggregation pipeline does server-side flattening (efficient)
- `$toString` converts ObjectId→String in MongoDB (no Python loop)
- Parquet format = columnar compression (10x smaller than CSV)
- Explicit null handling prevents ClickHouse type errors

#### 3.4 Stage Task (Parquet → ClickHouse Staging)

```python
@task(task_id=f'stage_{collection}')
def stage_to_clickhouse(collection: str):
    """
    Load Parquet file to ClickHouse staging table
    Uses clickhouse-driver for batch insert
    """
    from clickhouse_driver import Client

    # ClickHouse connection
    # TODO: Wrap in ClickHouseHook for connection pooling
    client = Client(
        host='clickhouse-host',
        port=9000,
        user='default',
        password='password',
        database='analytics',
        compression='lz4'
    )

    # Read Parquet
    parquet_file = os.path.join(
        os.getcwd(), 'include', 'data', f'{collection}.parquet'
    )

    if not os.path.exists(parquet_file):
        logging.warning(f"Parquet file not found: {parquet_file}")
        return

    df = pd.read_parquet(parquet_file)

    if df.empty:
        logging.info(f"No data to stage for {collection}")
        return

    # Truncate staging table for full load
    config = Variable.get('mongo_clickhouse_config', deserialize_json=True)
    if config['load_type'] == 'full':
        client.execute(f'TRUNCATE TABLE staging.{collection}')
        logging.info(f"Truncated staging.{collection}")

    # Batch insert
    batch_size = config.get('batch_size', 50000)
    data = [tuple(row) for row in df.values]

    total_inserted = 0
    for i in range(0, len(data), batch_size):
        batch = data[i:i+batch_size]
        client.execute(
            f'''
            INSERT INTO staging.{collection}
            (_id, orderId, status, userId, subsId, subscriptionType,
             createdAt, updatedAt)
            VALUES
            ''',
            batch
        )
        total_inserted += len(batch)
        logging.info(f"Batch {i//batch_size + 1}: inserted {len(batch)} rows")

    logging.info(f"Total staged: {total_inserted} rows")
```

**Performance Note:**
- Batch size 50K = sweet spot (10K-100K recommended)
- Native protocol (port 9000) faster than HTTP (port 8123)
- LZ4 compression reduces network transfer by ~70%

#### 3.5 Metadata Collection Task

```python
@task(task_id=f"{collection}_collect_metadata")
def collect_metadata(collection: str):
    """
    Track max timestamp for incremental loads
    Stores in Airflow Variable: {collection}_max_timestamp
    """
    from clickhouse_driver import Client

    client = Client(
        host='clickhouse-host',
        port=9000,
        user='default',
        password='password',
        database='analytics'
    )

    # Get max updatedAt from staging
    result = client.execute(
        f'SELECT max(updatedAt) FROM staging.{collection}'
    )

    max_timestamp = result[0][0]

    if max_timestamp:
        timestamp_str = max_timestamp.isoformat()
        Variable.set(f'{collection}_max_timestamp', timestamp_str)
        logging.info(f"Updated watermark: {timestamp_str}")
    else:
        logging.warning("No data in staging, watermark not updated")
```

#### 3.6 Branching Task

```python
@task.branch
def choose_load_path(config: dict):
    """Route to full or delta load path"""
    if config['load_type'] == 'full':
        return ['full_transform', 'full_load']
    elif config['load_type'] == 'delta':
        return ['delta_transform', 'cdc_load']

branch_task = choose_load_path(config)
```

#### 3.7 Task Dependencies

```python
# Dynamic task generation
for collection in source_collections:

    extract_task = extract_mongo(collection, config)
    stage_task = stage_to_clickhouse(collection)
    metadata_task = collect_metadata(collection)

    # Chain
    (
        extract_task >>
        stage_task >>
        metadata_task >>
        branch_task >>
        full_transform >>
        full_load
    )

    branch_task >> delta_transform >> cdc_load
```

---

### Phase 4: SQL Transform & Load

#### 4.1 Create File: `include/sql/mongo_clickhouse/renewals_transform.sql`

**Full Load Transform:**
```sql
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
```

#### 4.2 Create File: `include/sql/mongo_clickhouse/renewals_transform_delta.sql`

**Delta Transform (with change detection):**
```sql
-- Truncate temp
TRUNCATE TABLE temp.renewals;

-- New records (not in data warehouse)
INSERT INTO temp.renewals (...)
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
FROM staging.renewals s
LEFT JOIN data_model.renewals d
    ON s.orderId = d.order_id AND d.etl_current_ind = 'Y'
WHERE d.order_id IS NULL;

-- Changed records (detect via hash comparison)
INSERT INTO temp.renewals (...)
SELECT
    cityHash64(d.order_id, toString(now())) as etl_key,
    coalesce(s.orderId, d.order_id) as order_id,
    coalesce(s.status, d.status) as status,
    coalesce(s.userId, d.user_id) as user_id,
    coalesce(s.subsId, d.subscription_id) as subscription_id,
    coalesce(s.subscriptionType, d.subscription_type) as subscription_type,
    coalesce(s.createdAt, d.created_at) as created_at,
    coalesce(s.updatedAt, d.updated_at) as updated_at,
    today() as etl_start_date,
    toDate('9999-12-31') as etl_end_date,
    'Y' as etl_current_ind,
    now() as etl_timestamp
FROM data_model.renewals d
INNER JOIN staging.renewals s ON d.order_id = s.orderId
WHERE d.etl_current_ind = 'Y'
  AND cityHash64(s.status, s.subscriptionType) !=
      cityHash64(d.status, d.subscription_type);
```

#### 4.3 Create File: `include/sql/mongo_clickhouse/full_load.sql`

**Full Load (ReplacingMergeTree approach):**
```sql
-- Truncate target
TRUNCATE TABLE data_model.renewals;

-- Insert all records
INSERT INTO data_model.renewals
SELECT * FROM temp.renewals;
```

**Alternative SCD Type 2 approach:**
```sql
-- Create backup
CREATE TABLE data_model.renewals_backup AS data_model.renewals;

-- Truncate and reload
TRUNCATE TABLE data_model.renewals;
INSERT INTO data_model.renewals SELECT * FROM temp.renewals;

-- Validate row count, then drop backup
-- DROP TABLE data_model.renewals_backup;
```

#### 4.4 Create File: `include/sql/mongo_clickhouse/cdc_load.sql`

**Delta Load (SCD Type 2 pattern):**
```sql
-- Step 1: Expire changed records
ALTER TABLE data_model.renewals UPDATE
    etl_end_date = today() - 1,
    etl_current_ind = 'N',
    etl_timestamp = now()
WHERE order_id IN (SELECT order_id FROM temp.renewals)
  AND etl_current_ind = 'Y'
  AND cityHash64(status, subscription_type) != (
      SELECT cityHash64(status, subscription_type)
      FROM temp.renewals t
      WHERE t.order_id = data_model.renewals.order_id
  );

-- Step 2: Insert new versions of changed records
INSERT INTO data_model.renewals
SELECT * FROM temp.renewals
WHERE order_id IN (
    SELECT order_id
    FROM data_model.renewals
    WHERE etl_current_ind = 'N'
);

-- Step 3: Insert completely new records
INSERT INTO data_model.renewals
SELECT t.*
FROM temp.renewals t
LEFT JOIN data_model.renewals d ON t.order_id = d.order_id
WHERE d.order_id IS NULL;
```

**Alternative ReplacingMergeTree approach (simpler):**
```sql
-- Just insert - automatic deduplication on order_id
INSERT INTO data_model.renewals
SELECT * FROM temp.renewals;

-- Query with FINAL for deduplicated results
-- SELECT * FROM data_model.renewals FINAL WHERE order_id = 'xxx';
```

#### 4.5 Create SQL Operator Tasks in DAG

```python
# In mongo_to_clickhouse.py

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

# Full load transform
full_transform = SQLExecuteQueryOperator(
    task_id='full_transform',
    conn_id='clickhouse',
    sql='renewals_transform.sql',
)

full_load = SQLExecuteQueryOperator(
    task_id='full_load',
    conn_id='clickhouse',
    sql='full_load.sql'
)

# Delta load transform
delta_transform = SQLExecuteQueryOperator(
    task_id='delta_transform',
    conn_id='clickhouse',
    sql='renewals_transform_delta.sql',
)

cdc_load = SQLExecuteQueryOperator(
    task_id='cdc_load',
    conn_id='clickhouse',
    sql='cdc_load.sql',
)
```

---

### Phase 5: Testing & Validation

#### 5.1 DAG Integrity Tests

```bash
# Run DAG integrity tests
astro dev pytest tests/dags/test_dag_integrity.py --args "-k mongo_to_clickhouse"
```

**Verify:**
- [ ] DAG imports without errors
- [ ] Has required tags
- [ ] Has retries >= 2

#### 5.2 Manual Testing Procedure

**Step 1: Full Load Test**
```bash
# 1. Set configuration
Variable: mongo_clickhouse_config
Value: {"load_type": "full", "collections": ["renewals"], ...}

# 2. Trigger DAG manually
astro dev bash
airflow dags trigger mongo_to_clickhouse

# 3. Verify in ClickHouse
clickhouse-client
SELECT count(*) FROM staging.renewals;
SELECT count(*) FROM data_model.renewals;
SELECT * FROM data_model.renewals LIMIT 5;

# 4. Check watermark
SELECT max(updatedAt) FROM staging.renewals;
# Should match Variable: orders_max_timestamp
```

**Step 2: Delta Load Test**
```bash
# 1. Insert new documents to MongoDB
# 2. Change configuration
Variable: mongo_clickhouse_config
Value: {"load_type": "delta", ...}

# 3. Trigger DAG
airflow dags trigger mongo_to_clickhouse

# 4. Verify only new records loaded
SELECT count(*) FROM staging.renewals;  -- Should be < total
SELECT max(updatedAt) FROM data_model.renewals;  -- Should be recent
```

**Step 3: Branching Logic Test**
```bash
# Verify full vs delta paths execute correctly
# Check Airflow UI task graph
# Full load: extract → stage → metadata → branch → full_transform → full_load
# Delta load: extract → stage → metadata → branch → delta_transform → cdc_load
```

#### 5.3 Data Quality Validation

**Row Count Reconciliation:**
```sql
-- MongoDB
db.renewals.countDocuments({})

-- ClickHouse
SELECT count(*) FROM data_model.renewals FINAL;
```

**Schema Validation:**
```sql
-- Verify all columns exist
DESCRIBE TABLE data_model.renewals;

-- Check for nulls in required fields
SELECT
    countIf(order_id = '') as null_order_ids,
    countIf(status = '') as null_status,
    countIf(user_id = '') as null_user_ids
FROM data_model.renewals;
```

**Deduplication Check:**
```sql
-- Count duplicates
SELECT
    order_id,
    count(*) as cnt
FROM data_model.renewals FINAL
GROUP BY order_id
HAVING cnt > 1;
-- Should return 0 rows
```

---

## Edge Cases & Considerations

### 1. Large Collections (>1M documents)

**Problem:** Memory overflow loading entire collection into DataFrame.

**Solution:** Cursor-based pagination
```python
def extract_mongo_batched(collection: str, batch_size=100000):
    cursor = mongo_collection.find(query_filter).batch_size(batch_size)

    chunk_num = 0
    for chunk_start in range(0, total_count, batch_size):
        batch = list(cursor.skip(chunk_start).limit(batch_size))

        # Process batch → Parquet
        df = pd.DataFrame(batch)
        output_file = f'include/data/{collection}_chunk_{chunk_num}.parquet'
        df.to_parquet(output_file)

        chunk_num += 1

    # Load all chunks to ClickHouse
```

### 2. Schema Evolution

**Problem:** MongoDB adds new field `"paymentMethod"`.

**Solution:** Alter ClickHouse table
```sql
-- Add column (backwards compatible)
ALTER TABLE staging.renewals ADD COLUMN paymentMethod Nullable(String);
ALTER TABLE data_model.renewals ADD COLUMN payment_method Nullable(String);

-- Update extract aggregation pipeline
pipeline = [
    {"$project": {
        ...
        "paymentMethod": {"$ifNull": ["$paymentMethod", ""]},  # Default for old docs
    }}
]
```

### 3. ObjectId Edge Cases

**Problem:** MongoDB `_id` as ObjectId vs String in different documents.

**Solution:** Explicit type conversion in aggregation
```python
pipeline = [
    {"$project": {
        "_id": {
            "$cond": {
                "if": {"$eq": [{"$type": "$_id"}, "objectId"]},
                "then": {"$toString": "$_id"},
                "else": "$_id"
            }
        }
    }}
]
```

### 4. Nested Documents

**Example:** `{"user": {"name": "John", "email": "john@example.com"}}`

**Solution:** Flatten in aggregation
```python
pipeline = [
    {"$project": {
        "orderId": 1,
        "user_name": "$user.name",       # Flatten nested field
        "user_email": "$user.email",
    }}
]
```

### 5. Arrays

**Example:** `{"items": [{"id": 1, "qty": 5}, {"id": 2, "qty": 3}]}`

**Options:**
1. **Separate table (normalized):**
   - `orders` table + `order_items` table (one-to-many)
   - Use `$unwind` in aggregation

2. **JSON string (denormalized):**
   ```python
   df['items_json'] = df['items'].apply(json.dumps)
   # ClickHouse: String column with JSON data
   ```

3. **ClickHouse Array type:**
   ```sql
   CREATE TABLE orders (
       order_id String,
       item_ids Array(Int32)
   )
   ```

### 6. Time Zone Handling

**MongoDB:** Stores UTC by default (ISODate).

**ClickHouse:** DateTime vs DateTime64(timezone).

**Solution:**
```python
# Extract with explicit UTC
df['createdAt'] = pd.to_datetime(df['createdAt'], utc=True)

# ClickHouse schema
createdAt DateTime  -- UTC
createdAt_local DateTime('America/New_York')  -- With timezone
```

### 7. Null vs Empty String

**MongoDB:** Field can be `null`, missing, or empty string.

**ClickHouse:** Nullable columns or default values.

**Solution:**
```python
# Python: Explicit defaults
df['subsId'] = df['subsId'].fillna('')
df['subscriptionType'] = df['subscriptionType'].fillna('UNKNOWN')

# ClickHouse schema
subsId Nullable(String)
subscriptionType String DEFAULT 'UNKNOWN'
```

### 8. Incremental Load with Deletes

**Problem:** MongoDB document deleted, but delta load only tracks `updatedAt`.

**Solutions:**

**Option 1:** Soft deletes in MongoDB
```python
# MongoDB schema
{"deleted": false, "deletedAt": null}

# Airflow extract
query_filter = {
    "updatedAt": {"$gt": watermark},
    "deleted": false
}
```

**Option 2:** Tombstone pattern
```python
# Mark as deleted in ClickHouse
ALTER TABLE data_model.renewals UPDATE
    etl_current_ind = 'D',  # Deleted
    etl_end_date = today()
WHERE order_id NOT IN (SELECT orderId FROM staging.renewals);
```

**Option 3:** Full reconciliation
```python
# Periodic full load (weekly) to catch deletes
# Daily delta loads for performance
```

---

## File Organization Summary

```
etl-airflow/
├── dags/
│   └── mongo_to_clickhouse.py               # Main DAG (400+ lines)
│
├── include/
│   ├── sql/
│   │   └── mongo_clickhouse/
│   │       ├── create_tables.sql            # ClickHouse DDL
│   │       ├── renewals_transform.sql       # Full load transform
│   │       ├── renewals_transform_delta.sql # Delta load transform
│   │       ├── full_load.sql                # Full load to target
│   │       └── cdc_load.sql                 # SCD Type 2 CDC
│   │
│   ├── data/
│   │   └── renewals.parquet                 # Temp staging (gitignored)
│   │
│   └── operators/
│       └── clickhouse_hook.py               # (Optional) Custom ClickHouseHook
│
├── requirements.txt                         # Add clickhouse-driver, pandas, pyarrow
└── clickhouse-plan.md                       # This planning document
```

---

## Dependencies Summary

**New Python Packages:**
```
clickhouse-driver>=0.2.7
pandas>=2.0.0
pyarrow>=14.0.0
python-dateutil>=2.8.0
```

**Airflow Connections:**
- `mongodb` (MongoDB connection)
- `clickhouse` (ClickHouse connection)

**Airflow Variables:**
- `mongo_clickhouse_config` (pipeline configuration)
- `orders_max_timestamp` (auto-created watermark)

**ClickHouse Setup:**
- 3 databases: `staging`, `temp`, `data_model`
- 3 tables per database: `orders` staging, temp, final

---

## Performance Optimizations

### Extract Phase
- MongoDB aggregation pipeline (server-side)
- Projection to reduce data transfer
- Batch processing for large collections

### Stage Phase
- Parquet format (10x compression vs CSV)
- Batch inserts (50K rows = optimal)
- Native protocol (port 9000) not HTTP

### Transform Phase
- ClickHouse SQL (in-database transformation)
- PREWHERE optimization for filtering
- Partitioning for query pruning

### Load Phase
- ReplacingMergeTree (automatic deduplication)
- Async inserts (server-side batching)
- No explicit merge needed

---

## Production Readiness Checklist

**Code Quality:**
- [ ] Follows DAG_STANDARDS.md
- [ ] TaskFlow API (`@task` decorators)
- [ ] Error handling with descriptive messages
- [ ] Comprehensive logging
- [ ] Type hints and docstrings

**Configuration:**
- [ ] Variables created and validated
- [ ] Connections configured
- [ ] Tags added (minimum 2)
- [ ] Retries configured (>=2)
- [ ] Schedule set appropriately

**SQL:**
- [ ] Files in `include/sql/mongo_clickhouse/`
- [ ] One file per operation
- [ ] DDL in `create_tables.sql`
- [ ] Comments explaining logic

**Testing:**
- [ ] Passes DAG integrity tests
- [ ] Full load tested manually
- [ ] Delta load tested manually
- [ ] Branching logic verified
- [ ] Row counts reconciled

**Documentation:**
- [ ] README section added
- [ ] Schema mapping documented
- [ ] Configuration examples provided
- [ ] Troubleshooting guide

---

## Alternative: ReplacingMergeTree vs SCD Type 2

### Option 1: ReplacingMergeTree (Recommended for ClickHouse)

**Pros:**
- ClickHouse-native deduplication
- Simpler load logic (just INSERT)
- Automatic merge during background operations
- Query with FINAL for deduplicated view

**Cons:**
- No historical tracking (latest version only)
- FINAL queries slightly slower
- Merge not immediate (background process)

**Implementation:**
```sql
ENGINE = ReplacingMergeTree(etl_timestamp)
ORDER BY (order_id, updated_at)

-- Load
INSERT INTO data_model.renewals SELECT * FROM temp.renewals;

-- Query
SELECT * FROM data_model.renewals FINAL WHERE order_id = 'xxx';
```

### Option 2: SCD Type 2 (Like Snowflake pattern)

**Pros:**
- Complete history tracking
- Immediate visibility of changes
- Standard data warehousing pattern
- No FINAL clause needed

**Cons:**
- More complex load logic (UPDATE + INSERT)
- More storage (keeps all versions)
- Slower queries without filtering on current_ind

**Implementation:**
```sql
ENGINE = MergeTree()
ORDER BY (order_id, etl_timestamp)

-- Load (CDC pattern in cdc_load.sql)
-- 1. Expire old versions
-- 2. Insert new versions
-- 3. Insert net-new records

-- Query
SELECT * FROM data_model.renewals WHERE etl_current_ind = 'Y';
```

**Recommendation for POC:** Start with ReplacingMergeTree (simpler). Migrate to SCD Type 2 if historical tracking required.

---

## Verification Plan

### Post-Implementation Validation

**1. Extract Phase:**
```bash
# Check Parquet file created
ls -lh include/data/renewals.parquet

# Inspect Parquet schema
parquet-tools schema include/data/renewals.parquet

# Row count
parquet-tools rowcount include/data/renewals.parquet
```

**2. Stage Phase:**
```sql
-- ClickHouse validation
SELECT count(*) FROM staging.renewals;
SELECT * FROM staging.renewals LIMIT 5;

-- Check partitions
SELECT partition, count(*)
FROM system.parts
WHERE table = 'renewals' AND database = 'staging'
GROUP BY partition;
```

**3. Transform Phase:**
```sql
-- Verify temp table populated
SELECT count(*) FROM temp.renewals;

-- Check ETL metadata
SELECT
    etl_start_date,
    etl_end_date,
    etl_current_ind,
    count(*) as cnt
FROM temp.renewals
GROUP BY etl_start_date, etl_end_date, etl_current_ind;
```

**4. Load Phase:**
```sql
-- Final table validation
SELECT count(*) FROM data_model.renewals;

-- Deduplication check
SELECT order_id, count(*) as cnt
FROM data_model.renewals FINAL
GROUP BY order_id
HAVING cnt > 1;  -- Should be 0

-- Sample records
SELECT * FROM data_model.renewals FINAL LIMIT 10;
```

**5. Watermark Validation:**
```bash
# Airflow CLI
airflow variables get orders_max_timestamp

# Should match MongoDB max
# db.renewals.find().sort({updatedAt: -1}).limit(1)
```

---

## Monitoring & Observability

**Metrics to Track:**
- Extract row count per run
- Stage row count per run
- Load row count per run
- Watermark progression
- Task duration trends
- Error rates

**Logging Strategy:**
```python
# In each task
logging.info(f"Extracted {row_count} documents from {collection}")
logging.info(f"Staged {row_count} rows to ClickHouse")
logging.info(f"Watermark updated: {max_timestamp}")
logging.error(f"Failed to process {collection}: {error}")
```

**Alerting Rules:**
- Zero rows extracted (if data expected)
- Task failure (>2 retries)
- Watermark not progressing
- Row count discrepancies (MongoDB vs ClickHouse)

---

## Next Steps After POC

1. **Add more collections:** Generalize pattern for subscriptions, users, etc.
2. **Optimize batch sizes:** Profile different batch sizes (10K, 50K, 100K)
3. **Add monitoring dashboard:** Grafana + ClickHouse metrics
4. **Implement data quality checks:** Row counts, null checks, duplication checks
5. **Add unit tests:** Test document flattening, type conversions
6. **Document operational runbook:** How to handle failures, reprocess data
7. **Consider CDC streaming:** MongoDB Change Streams → Kafka → ClickHouse for real-time

---

## Critical Files to Create

1. **`dags/mongo_to_clickhouse.py`** - Main DAG file (400+ lines)
2. **`include/sql/mongo_clickhouse/create_tables.sql`** - ClickHouse DDL for renewals tables
3. **`include/sql/mongo_clickhouse/renewals_transform.sql`** - Full transform
4. **`include/sql/mongo_clickhouse/renewals_transform_delta.sql`** - Delta transform
5. **`include/sql/mongo_clickhouse/full_load.sql`** - Full load logic
6. **`include/sql/mongo_clickhouse/cdc_load.sql`** - CDC SCD Type 2 logic
7. **`requirements.txt`** - Update with clickhouse-driver, pandas, pyarrow

---

## Estimated Implementation Time

- **Phase 1 (Setup):** 1 hour - dependencies, connections, variables
- **Phase 2 (DDL):** 1 hour - create ClickHouse tables
- **Phase 3 (DAG):** 4 hours - implement extract, stage, transform, load tasks
- **Phase 4 (SQL):** 2 hours - write transform and load SQL files
- **Phase 5 (Testing):** 2 hours - manual testing, validation, debugging

**Total:** ~10 hours for production-ready POC

---

## Success Criteria

Pipeline is successful when:

✅ Full load extracts all MongoDB documents
✅ Documents correctly transformed (ObjectId→String, nested fields flattened)
✅ ClickHouse tables populated with correct schema
✅ Row counts match (MongoDB ↔ ClickHouse)
✅ Delta load extracts only new/updated documents
✅ Watermark tracking works correctly
✅ Branching logic routes to correct transform paths
✅ Deduplication works (no duplicate order_id in FINAL query)
✅ ETL metadata fields populated correctly
✅ DAG passes integrity tests
✅ No errors in Airflow logs
✅ Performance acceptable (<10 min for 100K documents)

---

**END OF PLAN**
