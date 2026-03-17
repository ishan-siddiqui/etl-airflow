## Setup an Airflow project on your local

1. Install Astro CLI using brew install astro
2. Initialize an Airflow project using astro dev init
3. Start your local Airflow environment using astro dev start

For detailed instructions, see [Astro CLI docs](https://docs.astronomer.io/astro/cli/overview).

## Assuming the following details about our data stack:

- **Source database:** PostgreSQL
- **Target database:** Snowflake
- **Sync Frequency:** Inter-day (Batch)
- **Source tables:** customer, customer_address, customer_payment
- **Target table:** customer
- **Sync type:** Full sync followed by daily incremental syncs based on a timestamp column in source, updated_at
- **SCD Type:** Target table is a SCD Type 2

### Example pipeline - etl_db_to_db.py

Setup SQL in: `include/setup/`

DAG sql in: `include/etl_db_to_db/`

### Variable for the example pipeline:

```
{
"load_type": "full",
"source_tables": ["customer", "customer_address", "customer_payment"]
}
```

### Connections used:

- snowflake=`snowflake://<YOURUSER>:<YOURPASSWORD>@/<YOUR-SCHEMA>?__extra__=%7B%22account%22%3A+%22<YOUR-ACCOUNT>%22%2C+%22warehouse%22%3A+%22<YOUR-WAREHOUSE>%22%2C+%22database%22%3A+%22<YOUR-DATABASE>%22%2C+%22region%22%3A+%22<YOUR-REGION>%22%2C+%22role%22%3A+%22<YOUR-ROLE>%22%2C+%22insecure_mode%22%3A+false%7D`

- aws=`aws://<YOUR_ACCESS_ID>:<YOUR_SECRET_KEY>@`

- postgres=`postgres://<YOUR_POSTGRES_USER>:<YOURPASSWORD>@<YOUR-RDS-NAME>.<YOUR-RDS-ID>.<YOUR-REGION>.rds.amazonaws.com:5432/<YOUR-DATABASE>?__extra__=%7B%7D`

To see how to export your connections in URI format see, [Import and export Airflow objects using Astro CLI](https://docs.astronomer.io/astro/import-export-connections-variables#using-the-astro-cli-local-environments-only).

---

## MongoDB → ClickHouse Pipeline

### Pipeline: mongo_to_clickhouse.py

**Data Flow:** MongoDB (document store) → ClickHouse (columnar OLAP)

**POC Collection:** `changejar.renewals`

This pipeline bridges the document-to-relational impedance mismatch by transforming MongoDB documents into ClickHouse's columnar schema.

### Architecture

```
MongoDB Collection (documents)
    ↓ Phase 1: EXTRACT (aggregation pipeline)
Python Objects (flattened)
    ↓ Phase 2: STAGE (Parquet → ClickHouse)
ClickHouse Staging Table (MergeTree)
    ↓ Phase 3: TRANSFORM (add ETL metadata)
ClickHouse Temp Table
    ↓ Phase 4: LOAD (CDC or full)
ClickHouse Data Model (ReplacingMergeTree)
```

### Key Features

- **Server-side transformation:** MongoDB aggregation pipelines flatten nested documents
- **Parquet intermediate format:** Columnar compression (10x smaller than CSV)
- **ReplacingMergeTree:** ClickHouse-native deduplication (latest `etl_timestamp` wins)
- **No S3 staging:** Direct batch inserts via native TCP protocol
- **Watermark tracking:** Incremental delta loads based on `updatedAt`

### Configuration Variable

```json
{
  "load_type": "full",
  "collections": ["renewals"],
  "batch_size": 50000,
  "mongodb_database": "changejar",
  "clickhouse_database": "analytics",
  "clickhouse_host": "localhost",
  "clickhouse_port": 9000
}
```

**Variable Name:** `mongo_clickhouse_config`

**Watermark Variables (auto-created):**
- `renewals_max_timestamp` → "2025-03-21T19:31:34.000Z"

### Connections Required

**MongoDB:**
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

**ClickHouse:**
```
Connection ID: clickhouse
Type: Generic
Host: <clickhouse-host>
Port: 9000
Schema: analytics
Login: default
Password: <password>
Extra: {"secure": false, "compression": "lz4"}
```

### SQL Files

Located in `include/sql/mongo_clickhouse/`:
- `create_tables.sql` - ClickHouse DDL (staging, temp, data_model databases)
- `renewals_transform.sql` - Full load transformation
- `renewals_transform_delta.sql` - Delta load transformation with change detection
- `full_load.sql` - Full reload to target table
- `cdc_load.sql` - SCD Type 2 CDC logic

### Schema Design

**Staging Table:** Raw MongoDB data
```sql
CREATE TABLE staging.renewals (
    _id String,
    orderId String,
    status String,
    userId String,
    subsId String,
    subscriptionType String,
    createdAt DateTime,
    updatedAt DateTime
) ENGINE = MergeTree()
```

**Data Model:** With ETL metadata and deduplication
```sql
CREATE TABLE data_model.renewals (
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
```

### Running the Pipeline

**Full Load (manual trigger only):**
```bash
# 1. Set configuration
airflow variables set mongo_clickhouse_config '{"load_type": "full", "collections": ["renewals"], ...}'

# 2. Create ClickHouse tables (one-time setup)
clickhouse-client < include/sql/mongo_clickhouse/create_tables.sql

# 3. Trigger DAG
airflow dags trigger mongo_to_clickhouse
```

**Delta Load (scheduled or manual):**
```bash
# Update configuration
airflow variables set mongo_clickhouse_config '{"load_type": "delta", ...}'

# DAG runs on schedule or trigger manually
```

### Query Deduplicated Data

```sql
-- Use FINAL keyword for deduplicated results
SELECT * FROM data_model.renewals FINAL WHERE order_id = 'xxx';

-- Or filter current records only
SELECT * FROM data_model.renewals WHERE etl_current_ind = 'Y';
```

---

📋 Pipeline Patterns Documented

  Based on your etl_db_to_db.py, I documented:

  1. Full vs Delta Load Logic - Branching based on config
  2. Dynamic Task Generation - Loop over source_tables
  3. Metadata Tracking - Store {table}_max_updated watermarks
  4. Safety Checks - Prevent scheduled full loads
  5. PostgreSQL COPY Pattern - Efficient bulk extraction
  6. S3 Staging - Intermediate storage layer
  7. SCD Type 2 CDC - Complete change data capture logic
  8. Snowflake Stage → Transform → Load - 3-stage pattern

  ---
  🚀 How to Use

  For New DAGs:

  1. Start with QUICK_REFERENCE.md - Copy the essential template
  2. Check DAG_STANDARDS.md - Follow patterns for your use case
  3. Reference dags/etl_db_to_db.py - See it in action
  4. Test - Run astro dev pytest before committing
  5. Checklist - Use the pre-commit checklist in DAG_STANDARDS.md

  For Code Reviews:

  - Use DAG_STANDARDS.md as the review guide
  - Check against the "Anti-Patterns" section
  - Verify the pre-commit checklist is complete

  For Onboarding:

  1. Read QUICK_REFERENCE.md (quick overview)
  2. Study etl_db_to_db.py (reference implementation)
  3. Deep dive into DAG_STANDARDS.md (detailed patterns)

  ---
  📊 Files Committed

  DAG_STANDARDS.md    # 30KB, 1,004 lines - Comprehensive guide
  QUICK_REFERENCE.md  #  8KB,   361 lines - Quick lookup

  Total: 38KB of documentation, 1,365 lines covering every aspect of DAG development in this project.

  ---
  ✨ Next Steps

  All future DAGs must:
  - Follow these standards
  - Pass the 3 integrity tests (import, tags, retries)
  - Organize SQL in include/sql/{pipeline_name}/
  - Use Airflow 3 syntax
  - Include proper error handling and logging

  You can now:
  - Share QUICK_REFERENCE.md with your team for quick onboarding
  - Use DAG_STANDARDS.md as the single source of truth for DAG development
  - Reference these docs in code reviews
  - Enforce standards with the automated tests

  Your codebase now has clear, documented standards that all team members can follow! 🎉