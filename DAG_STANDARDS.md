# DAG Development Standards & Best Practices

**Based on:** PostgreSQL → S3 → Snowflake ETL Pipeline
**Reference DAG:** `etl_db_to_db.py`
**Last Updated:** March 2026 (Airflow 3.1)

This document outlines the coding standards, folder structure, and best practices that **ALL DAGs** in this project must follow.

---

## Table of Contents

1. [Project Structure](#project-structure)
2. [DAG Design Patterns](#dag-design-patterns)
3. [Naming Conventions](#naming-conventions)
4. [SQL Organization](#sql-organization)
5. [Variable & Configuration Management](#variable--configuration-management)
6. [Error Handling & Safety](#error-handling--safety)
7. [Logging Standards](#logging-standards)
8. [Code Quality Rules](#code-quality-rules)
9. [Testing Requirements](#testing-requirements)
10. [Complete Example Breakdown](#complete-example-breakdown)

---

## Project Structure

### Standard Folder Layout

```
etl-airflow/
├── dags/                           # DAG definitions (Python files)
│   ├── etl_db_to_db.py            # ✅ Reference implementation
│   ├── custom_op_etl_db_to_db.py  # ✅ Custom operator version
│   └── your_new_dag.py            # Your DAG here
│
├── include/                        # Shared resources
│   ├── operators/                  # Custom operators
│   │   └── app_operators.py       # Reusable operator classes
│   │
│   ├── sql/                        # SQL files organized by pipeline
│   │   ├── etl_db_to_db/          # ✅ Pipeline-specific folder
│   │   │   ├── stage.sql          # Load to staging
│   │   │   ├── customer_transform.sql    # Delta transform
│   │   │   ├── full_customer_transform.sql  # Full transform
│   │   │   ├── cdc_load.sql       # SCD Type 2 load
│   │   │   ├── get_max_date.sql   # Metadata collection
│   │   │   └── *.sql              # Other operations
│   │   │
│   │   └── your_pipeline/         # Create pipeline-specific folder
│   │       └── *.sql
│   │
│   ├── data/                       # Temporary CSV staging
│   │   └── {table_name}.csv       # Generated at runtime
│   │
│   └── setup/                      # Database initialization scripts
│       ├── oltp.sql               # Source database setup
│       └── dwh.sql                # Target warehouse setup
│
├── tests/                          # Test files
│   └── dags/
│       └── test_dag_integrity.py  # DAG validation tests
│
├── requirements.txt                # Python dependencies
├── Dockerfile                      # Astro Runtime configuration
└── CLAUDE.md                       # Project documentation
```

### **RULES:**
- ✅ **DO:** Organize SQL by pipeline in `include/sql/{pipeline_name}/`
- ✅ **DO:** Keep DAG definitions in `dags/` directory only
- ✅ **DO:** Put reusable operators in `include/operators/`
- ❌ **DON'T:** Mix SQL files from different pipelines in the same folder
- ❌ **DON'T:** Put SQL inline in Python code (use separate `.sql` files)

---

## DAG Design Patterns

### Pattern 1: TaskFlow API (Recommended)

```python
from datetime import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

with DAG(
    'my_pipeline',
    start_date=datetime(2023, 1, 1),
    schedule='@daily',
    catchup=False,
    tags=['etl', 'production'],                    # ✅ REQUIRED
    default_args={'retries': 2},                   # ✅ REQUIRED (≥2)
    template_searchpath='include/sql/my_pipeline'  # ✅ Enable SQL templating
) as dag:

    @task(multiple_outputs=True)
    def get_config(**context):
        """Fetch runtime configuration from Airflow Variables"""
        config = Variable.get('my_pipeline_config', deserialize_json=True)
        # Validate config here
        return config

    @task
    def extract_data(table: str, config: dict):
        """Extract data from source"""
        # Implementation
        pass

    # Define task dependencies
    config = get_config()
    extract_data('customers', config)
```

### Pattern 2: Dynamic Task Generation

```python
# ✅ GOOD: Generate tasks in a loop for multiple tables
source_tables = ['customer', 'order', 'product']

for table in source_tables:
    @task(task_id=f'{table}_extract')
    def extract(table_name: str):
        # Logic here
        pass

    extract_task = extract(table)
```

### Pattern 3: Branching Logic

```python
@task.branch
def choose_load_path(load_type: str):
    """Route to full or incremental load based on configuration"""
    if load_type == 'full':
        return ['full_transform', 'full_load']
    elif load_type == 'delta':
        return ['incremental_transform', 'cdc_load']
    else:
        raise ValueError(f"Invalid load_type: {load_type}")

# Use in dependency chain
branch_task = choose_load_path(config['load_type'])
branch_task >> [full_path_tasks, delta_path_tasks]
```

### **RULES:**
- ✅ **DO:** Use TaskFlow API (`@task`) for new DAGs
- ✅ **DO:** Use `@task.branch` for conditional logic
- ✅ **DO:** Generate tasks dynamically for similar operations on multiple entities
- ✅ **DO:** Return dictionaries from `@task(multiple_outputs=True)` for downstream tasks
- ❌ **DON'T:** Use SubDAGs (deprecated in Airflow 3)
- ❌ **DON'T:** Use `schedule_interval` (use `schedule` in Airflow 3)

---

## Naming Conventions

### DAG Names
```python
# ✅ GOOD
'etl_db_to_db'           # Clear, descriptive, snake_case
'mongo_to_mysql'         # Source_to_target pattern
'customer_data_sync'     # Business process name

# ❌ BAD
'DAG1'                   # Not descriptive
'ETL-Pipeline'           # Hyphens not recommended
'MyPipeline'             # CamelCase not standard
```

### Task IDs
```python
# ✅ GOOD
task_id='customer_extract'           # entity_action
task_id='load_customer'              # action_entity
task_id='customer_get_max_date'      # entity_action_details
task_id=f'{table}_extract'           # Dynamic with f-string

# ❌ BAD
task_id='task1'                      # Not descriptive
task_id='extractCustomer'            # CamelCase
task_id='customer-extract'           # Hyphens not recommended
```

### SQL File Names
```python
# ✅ GOOD (Operation-focused)
'stage.sql'                  # Load to staging layer
'customer_transform.sql'     # Transform specific entity
'cdc_load.sql'              # CDC/SCD Type 2 logic
'get_max_date.sql'          # Metadata collection
'full_load.sql'             # Full refresh operation

# ❌ BAD
'query1.sql'                # Not descriptive
'CustomerTransform.sql'     # CamelCase
'final_query.sql'           # Ambiguous
```

### Airflow Variables
```python
# ✅ GOOD (Pattern: {entity}_{attribute})
Variable.get('customer_max_updated')      # Metadata tracking
Variable.get('pipeline_config')           # Configuration dict
Variable.get('etl_db_to_db_settings')    # Pipeline-specific

# ❌ BAD
Variable.get('var1')                     # Not descriptive
Variable.get('MaxDate')                  # CamelCase
Variable.get('customer-data')            # Hyphens
```

### **RULES:**
- ✅ **DO:** Use `snake_case` for all Python identifiers
- ✅ **DO:** Make names self-documenting
- ✅ **DO:** Follow `{entity}_{action}` or `{action}_{entity}` pattern for tasks
- ✅ **DO:** Use descriptive, operation-focused names for SQL files
- ❌ **DON'T:** Use generic names like `task1`, `query`, `data`
- ❌ **DON'T:** Use `CamelCase` or `kebab-case`

---

## SQL Organization

### File Structure per Pipeline

```
include/sql/etl_db_to_db/
├── stage.sql                      # 1. Load raw data to staging
├── customer_transform.sql         # 2a. Delta transformations
├── full_customer_transform.sql    # 2b. Full load transformations
├── cdc_load.sql                   # 3a. SCD Type 2 CDC logic
├── full_load.sql                  # 3b. Full load to target
├── get_max_date.sql              # 4. Metadata collection
├── hard-delete-changes.sql       # (Optional) Handle deletes
└── soft-delete-changes.sql       # (Optional) Handle soft deletes
```

### SQL File Best Practices

#### 1. Use Jinja2 Templating for Parameters

```sql
-- ✅ GOOD: stage.sql with Jinja2 params
truncate table stage.{{ params.source_table }};

COPY INTO stage.{{ params.source_table }}
FROM @postgre_ext_stage/{{ params.source_table }}.csv
FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = ',');
```

```python
# Python side: Pass params to SQLExecuteQueryOperator
stage = SQLExecuteQueryOperator(
    task_id=f'load_{source_table}',
    conn_id='snowflake',
    sql='stage.sql',
    split_statements=True,
    params={"source_table": source_table}  # ✅ Pass as dict
)
```

#### 2. Python String Formatting for Dynamic SQL

```sql
-- get_max_date.sql with Python .format()
select max(updated_at)
from stage.{stage_table}
```

```python
# Python side: Use .format() before passing to Hook
with open('include/sql/get_max_date.sql', 'r') as f:
    sql = f.read()
sql = sql.format(stage_table=table_name)  # ✅ Format then execute
data = sf_hook.run(sql=sql, handler=lambda rs: rs.fetchall()[0][0])
```

#### 3. Split Multi-Statement SQL

```sql
-- ✅ GOOD: Use semicolons to separate statements
truncate table temp.customer;

-- Statement 2
insert into temp.customer(...)
select ...
from stage.customer;

-- Statement 3
insert into temp.customer(...)
select ...
where ...;
```

```python
# Python side: Enable split_statements
SQLExecuteQueryOperator(
    task_id='transform',
    sql='customer_transform.sql',
    split_statements=True  # ✅ REQUIRED for multi-statement SQL
)
```

### **RULES:**
- ✅ **DO:** One SQL file per logical operation
- ✅ **DO:** Use Jinja2 `{{ params.variable }}` for SQLExecuteQueryOperator
- ✅ **DO:** Use Python `.format()` for dynamic SQL in Hooks
- ✅ **DO:** Use semicolons to separate statements in multi-statement SQL
- ✅ **DO:** Set `split_statements=True` for multi-statement SQL
- ✅ **DO:** Add comments explaining complex logic
- ❌ **DON'T:** Mix Jinja2 and Python `.format()` in the same SQL file
- ❌ **DON'T:** Write SQL inline in Python (always use separate `.sql` files)

---

## Variable & Configuration Management

### Configuration Pattern

```python
# ✅ GOOD: Store config in Airflow Variables as JSON
# Variable name: 'customer' (matches entity/pipeline)
# Variable value (JSON):
{
    "load_type": "full",  # or "delta"
    "source_tables": ["customer", "customer_address", "customer_payment"]
}
```

```python
# In DAG: Fetch and validate
@task(multiple_outputs=True)
def get_dag_conf(**context):
    # Fetch with default fallback
    dag_conf = Variable.get('customer', deserialize_json=True, default_var={})

    # Validate required fields
    load_type = dag_conf.get('load_type', None)
    if load_type not in ['full', 'delta']:
        raise ValueError(f"Invalid load_type: {load_type}")

    # Business logic validation
    if context['dag_run'].run_type == "scheduled" and load_type == 'full':
        raise ValueError("Full run can't be scheduled! Must be manual.")

    return {"where_cond": where_cond, "load_type": load_type}
```

### Metadata Tracking Pattern

```python
# ✅ GOOD: Track incremental load watermarks
@task
def collect_metadata(source_table: str):
    """Store max timestamp for next incremental load"""
    sf_hook = SnowflakeHook(snowflake_conn_id='snowflake')

    with open('include/sql/get_max_date.sql', 'r') as f:
        sql = f.read()
    sql = sql.format(stage_table=source_table)

    max_date = sf_hook.run(sql=sql, handler=lambda rs: rs.fetchall()[0][0])

    if max_date:
        # Store in Variable for next run: {table}_max_updated
        Variable.set(
            f'{source_table}_max_updated',
            max_date.strftime('%Y-%m-%d %H:%M:%S.%f')
        )
```

### **RULES:**
- ✅ **DO:** Store configuration in Airflow Variables as JSON
- ✅ **DO:** Use `deserialize_json=True` when fetching JSON variables
- ✅ **DO:** Provide `default_var` for graceful degradation
- ✅ **DO:** Validate configuration early in the DAG
- ✅ **DO:** Track metadata (watermarks) in Variables with pattern `{table}_max_updated`
- ❌ **DON'T:** Hardcode configuration in DAG files
- ❌ **DON'T:** Store sensitive data in Variables (use Connections instead)

---

## Error Handling & Safety

### Safety Checks

```python
# ✅ GOOD: Prevent dangerous operations
@task
def get_dag_conf(**context):
    load_type = dag_conf.get('load_type')

    # Safety: Full loads should NEVER be scheduled (must be manual)
    if context['dag_run'].run_type == "scheduled" and load_type == 'full':
        raise ValueError(
            "Full run can't be scheduled!!! "
            "Might be left over from a previous run. Aborting..."
        )

    return config
```

```python
# ✅ GOOD: Validate prerequisites for delta loads
@task
def extract(source_table: str, load_type: str):
    if load_type == 'delta':
        max_updated = Variable.get(f'{source_table}_max_updated')
        if not max_updated:
            raise ValueError(
                f"MAX updated_at not found for {source_table} Delta load! "
                "Run a full load first. Aborting..."
            )
    # Continue with extraction
```

### Error Messages

```python
# ✅ GOOD: Descriptive, actionable error messages
raise ValueError("Full run can't be scheduled! Must be triggered manually.")
raise ValueError(f"Invalid load_type '{load_type}'. Must be 'full' or 'delta'.")
raise ValueError(f"MAX updated_at not found for Delta load! Run full load first.")

# ❌ BAD: Vague errors
raise Exception("Error")
raise ValueError("Invalid input")
```

### **RULES:**
- ✅ **DO:** Add safety checks for destructive operations
- ✅ **DO:** Validate prerequisites (e.g., watermark exists for delta loads)
- ✅ **DO:** Raise exceptions early with descriptive messages
- ✅ **DO:** Use specific exception types (`ValueError`, `KeyError`, etc.)
- ✅ **DO:** Include remediation steps in error messages
- ❌ **DON'T:** Use generic `Exception` (use specific exception types)
- ❌ **DON'T:** Silently fail or return `None` on errors

---

## Logging Standards

### Logging Best Practices

```python
import logging

# ✅ GOOD: Log at key decision points
@task
def extract(source_table: str, dag_conf: dict):
    if dag_conf['load_type'] == 'full':
        logging.info(f"Load Type: {dag_conf['load_type']}")
        sql = f"COPY {source_table} TO STDOUT WITH CSV DELIMITER ','"
    else:
        logging.info(f"Load Type: {dag_conf['load_type']}")
        max_updated = Variable.get(f'{source_table}_max_updated')
        logging.info(f"Delta load from: {max_updated}")
        sql = f"COPY ({query}) TO STDOUT WITH CSV DELIMITER ','"

    logging.info(f"Executing SQL: {sql}")
    pg_hook.copy_expert(sql, out_file)
    logging.info(f"Extracted {source_table} to {out_file}")
```

```python
# ✅ GOOD: Use appropriate log levels
logging.debug("Detailed debugging info")      # Development only
logging.info("Normal operation info")         # Key milestones
logging.warning("Something unexpected")       # Non-fatal issues
logging.error("Operation failed")             # Errors/exceptions
```

### **RULES:**
- ✅ **DO:** Log key decisions (full vs delta, branch choices)
- ✅ **DO:** Log SQL before execution for debugging
- ✅ **DO:** Log successful completions with metrics (row counts, etc.)
- ✅ **DO:** Use `logging.info()` for normal operations
- ✅ **DO:** Use `logging.error()` before raising exceptions
- ❌ **DON'T:** Use `print()` (use `logging` module)
- ❌ **DON'T:** Log sensitive data (passwords, PII)
- ❌ **DON'T:** Over-log in loops (log summary instead)

---

## Code Quality Rules

### Imports

```python
# ✅ GOOD: Organized imports
import os
import logging
from datetime import datetime

from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
```

**Order:**
1. Standard library imports
2. Blank line
3. Airflow core imports
4. Airflow provider imports
5. Local imports (custom operators)

### Connection Usage

```python
# ✅ GOOD: Use Hooks for database connections
pg_hook = PostgresHook(
    schema='postgres',
    postgres_conn_id='postgres'  # Matches Airflow Connection ID
)

sf_hook = SnowflakeHook(
    snowflake_conn_id='snowflake'  # Matches Airflow Connection ID
)

s3_hook = S3Hook(aws_conn_id='aws')  # Matches Airflow Connection ID
```

```python
# ✅ GOOD: Use SQLExecuteQueryOperator for SQL operations
transform = SQLExecuteQueryOperator(
    task_id='transform',
    conn_id='snowflake',      # ✅ Use conn_id, not {provider}_conn_id
    sql='customer_transform.sql',
    split_statements=True
)
```

### File Path Handling

```python
# ✅ GOOD: Use os.path.join for cross-platform compatibility
template_searchpath = os.path.join(os.getcwd(), 'include', 'sql', 'etl_db_to_db')

with open(os.path.join(os.getcwd(), 'include', 'sql', f'{table}.sql'), 'r') as f:
    sql = f.read()

out_file = os.path.join(os.getcwd(), 'include', 'data', f'{table}.csv')
```

### **RULES:**
- ✅ **DO:** Organize imports (stdlib → airflow → providers → local)
- ✅ **DO:** Use Hooks for database connections (never raw connections)
- ✅ **DO:** Use `os.path.join()` for file paths
- ✅ **DO:** Use context managers (`with`) for file operations
- ✅ **DO:** Use f-strings for string formatting
- ❌ **DON'T:** Use hardcoded file paths like `/path/to/file`
- ❌ **DON'T:** Use string concatenation for paths (`'folder/' + file`)

---

## Testing Requirements

### DAG Integrity Tests (REQUIRED)

All DAGs must pass these tests in `tests/dags/test_dag_integrity.py`:

#### 1. Import Test
```python
def test_file_imports(rel_path, rv):
    """DAG must import without errors"""
    # ✅ Your DAG must parse successfully
```

**Fix:** Ensure no syntax errors, missing imports, or Airflow 3 incompatibilities.

#### 2. Tags Test
```python
def test_dag_tags(dag_id, dag, fileloc):
    """DAG must have non-empty tags"""
    # ✅ Your DAG must have tags=['category', 'subcategory']
```

**Fix:**
```python
with DAG(
    'my_pipeline',
    tags=['etl', 'production', 'postgres'],  # ✅ REQUIRED
    ...
) as dag:
```

#### 3. Retries Test
```python
def test_dag_retries(dag_id, dag, fileloc):
    """DAG must have retries >= 2"""
    # ✅ Your DAG must have default_args={'retries': 2}
```

**Fix:**
```python
with DAG(
    'my_pipeline',
    default_args={'retries': 2},  # ✅ REQUIRED (minimum 2)
    ...
) as dag:
```

### Running Tests

```bash
# Run all DAG integrity tests
astro dev pytest tests/dags/test_dag_integrity.py

# Run tests for specific DAG
astro dev pytest tests/dags/test_dag_integrity.py --args "-k my_dag_name"
```

### **RULES:**
- ✅ **DO:** Ensure your DAG passes all integrity tests before committing
- ✅ **DO:** Add tags to every DAG (minimum 2 tags)
- ✅ **DO:** Set `default_args={'retries': 2}` (or higher)
- ✅ **DO:** Test locally with `astro dev pytest` before pushing
- ❌ **DON'T:** Commit DAGs with test failures
- ❌ **DON'T:** Skip tags or retries

---

## Complete Example Breakdown

### Reference Pipeline: PostgreSQL → S3 → Snowflake

**Data Flow:**
```
PostgreSQL (OLTP)
    ↓ extract (COPY TO CSV)
Local CSV Files
    ↓ upload
AWS S3 Bucket
    ↓ stage (COPY INTO)
Snowflake Staging Tables
    ↓ transform (JOIN)
Snowflake Temp Tables
    ↓ load (SCD Type 2 CDC)
Snowflake Data Model (DWH)
```

### Key Components

#### 1. **Configuration Task**
```python
@task(multiple_outputs=True)
def get_dag_conf(**context):
    """
    Purpose: Fetch runtime config and validate
    Returns: {"where_cond": str, "load_type": str}
    """
    dag_conf = Variable.get('customer', deserialize_json=True, default_var={})
    load_type = dag_conf.get('load_type', None)

    # Safety: Prevent scheduled full loads
    if context['dag_run'].run_type == "scheduled" and load_type == 'full':
        raise ValueError("Full run can't be scheduled!!!")

    # Build WHERE clause for delta loads
    if load_type == 'full':
        where_cond = None
    elif load_type == 'delta':
        where_cond = " where updated_at > '{max_date}'"
    else:
        raise ValueError("Invalid load type")

    return {"where_cond": where_cond, "load_type": load_type}
```

#### 2. **Branching Logic**
```python
@task.branch
def check_full_load(load_type: str):
    """
    Purpose: Route to full or delta path based on load_type
    Returns: List of task_ids to execute next
    """
    if load_type == 'full':
        return ['full_transform', 'full_load']
    elif load_type == 'delta':
        return ['transform', 'cdc_load']
```

#### 3. **Extract Task (Dynamic)**
```python
for source_table in ['customer', 'customer_address', 'customer_payment']:

    @task(task_id=f'{source_table}_extract')
    def extract(source_table: str, dag_conf: dict):
        """
        Purpose: Extract data from PostgreSQL using COPY command
        Output: CSV file in include/data/
        Side Effect: Uploads to S3
        """
        pg_hook = PostgresHook(schema='postgres', postgres_conn_id='postgres')

        out_file = os.path.join(os.getcwd(), 'include', 'data', f'{source_table}.csv')

        # Build SQL based on load type
        if dag_conf['load_type'] == 'full':
            sql = f"COPY {source_table} TO STDOUT WITH CSV DELIMITER ','"
        else:
            # Delta: Use watermark from previous run
            max_updated = Variable.get(f'{source_table}_max_updated')
            if not max_updated:
                raise ValueError("MAX updated_at not found for Delta load!")

            # Read and format SQL template
            with open(f'include/sql/{source_table}.sql', 'r') as sql_file:
                sql = sql_file.read()
            sql = sql.format(where_cond=dag_conf['where_cond']).format(max_date=max_updated)
            sql = f"COPY ({sql}) TO STDOUT WITH CSV DELIMITER ','"

        # Execute and upload
        pg_hook.copy_expert(sql, out_file)

        s3_hook = S3Hook(aws_conn_id='aws')
        s3_hook.load_file(
            filename=out_file,
            key=f'pg_data/{source_table}.csv',
            bucket_name='mk-edu',
            replace=True
        )
```

#### 4. **Stage Task (SQL Operator)**
```python
stage = SQLExecuteQueryOperator(
    task_id=f'load_{source_table}',
    conn_id='snowflake',
    sql='stage.sql',           # Uses Jinja2 templating
    split_statements=True,      # Multiple SQL statements in file
    params={"source_table": source_table}  # Pass to Jinja2
)
```

**SQL File:** `include/sql/etl_db_to_db/stage.sql`
```sql
truncate table stage.{{ params.source_table }};

COPY INTO stage.{{ params.source_table }}
FROM @postgre_ext_stage/{{ params.source_table }}.csv
FILE_FORMAT = (TYPE = CSV FIELD_DELIMITER = ',');
```

#### 5. **Metadata Collection**
```python
@task(task_id=f"{source_table}_get_max_date")
def collect_metadata(source_table: str):
    """
    Purpose: Track max timestamp for next incremental load
    Side Effect: Updates Airflow Variable {table}_max_updated
    """
    sf_hook = SnowflakeHook(snowflake_conn_id='snowflake')

    with open('include/sql/get_max_date.sql', 'r') as f:
        sql = f.read()
    sql = sql.format(stage_table=source_table)  # Python .format()

    max_date = sf_hook.run(
        sql=sql,
        handler=lambda result_set: result_set.fetchall()[0][0]
    )

    if max_date:
        Variable.set(
            f'{source_table}_max_updated',
            max_date.strftime('%Y-%m-%d %H:%M:%S.%f')
        )
```

#### 6. **Transform Tasks (Conditional)**

**Delta Transform:** `customer_transform.sql`
```sql
truncate table temp.customer;

-- Insert new records
insert into temp.customer(...)
select
    md5(c.id || current_timestamp) as etl_key,
    c.id,
    c.name,
    ca.address,
    cp.payment_method,
    current_date as etl_start_date,
    '9999-12-31' as etl_end_date,
    'Y' as etl_current_ind,
    current_timestamp as etl_timestamp
from stage.customer c
left join stage.customer_address ca on c.id = ca.cust_id
left join stage.customer_payment cp on c.id = cp.cust_id;

-- Insert changed records
insert into temp.customer(...)
select ...
from data_model.customer tgt
left join stage.customer c on tgt.id = c.id
where changes detected;
```

**Full Transform:** `full_customer_transform.sql`
```sql
insert overwrite into temp.customer(...)
select
    md5(c.id || current_timestamp) as etl_key,
    c.id,
    c.name,
    ca.address,
    cp.payment_method,
    current_date as etl_start_date,
    '9999-12-31' as etl_end_date,
    'Y' as etl_current_ind,
    current_timestamp as etl_timestamp
from stage.customer c
left join stage.customer_address ca on c.id = ca.cust_id
left join stage.customer_payment cp on c.id = cp.cust_id;
```

#### 7. **CDC Load (SCD Type 2)**

**SQL File:** `cdc_load.sql`
```sql
-- Step 1: Expire changed records (set end date and current_ind = 'N')
update data_model.customer tgt
set
    tgt.etl_end_date = dateadd(day, -1, current_date),
    tgt.etl_current_ind = 'N',
    tgt.etl_timestamp = current_timestamp
from temp.customer src
where tgt.id = src.id
    and tgt.etl_current_ind = 'Y'
    and md5(tgt.name || tgt.address || tgt.payment_method) !=
        md5(src.name || src.address || src.payment_method);

-- Step 2: Insert new versions of changed records
insert into data_model.customer
select src.etl_key, src.id, src.name, ...
from temp.customer src
join (
    select * from data_model.customer
    where etl_current_ind = 'N'
    qualify row_number() over (partition by id order by etl_timestamp desc) = 1
) tgt on src.id = tgt.id
where md5 comparison shows change;

-- Step 3: Insert completely new records
insert into data_model.customer
select src.etl_key, src.id, src.name, ...
from temp.customer src
left join data_model.customer tgt on src.id = tgt.id
where tgt.id is null;
```

#### 8. **Task Dependencies**

```python
# For each table, create extraction → stage → metadata chain
for source_table in source_tables:
    extract_task = extract(source_table, dag_conf)
    stage_task = SQLExecuteQueryOperator(...)
    metadata_task = collect_metadata(source_table)

    # Chain: extract → stage → metadata → branch → transform → load
    (
        extract_task >>
        stage_task >>
        metadata_task >>
        check_full_load >>
        full_transform >>
        full_load
    )

    # Also: branch → delta transform → cdc load
    check_full_load >> transform >> cdc_load
```

**Dependency Graph:**
```
get_dag_conf
    ↓
[customer_extract, customer_address_extract, customer_payment_extract]
    ↓ (parallel)
[load_customer, load_customer_address, load_customer_payment]
    ↓ (parallel)
[customer_get_max_date, customer_address_get_max_date, customer_payment_get_max_date]
    ↓ (parallel)
check_full_load (branch)
    ├─→ full_transform → full_load (if full)
    └─→ transform → cdc_load (if delta)
```

---

## Checklist for New DAGs

Before committing a new DAG, verify:

- [ ] **DAG Structure**
  - [ ] Uses TaskFlow API (`@task`)
  - [ ] Has `tags=['category', 'type']` (minimum 2 tags)
  - [ ] Has `default_args={'retries': 2}` (or higher)
  - [ ] Uses `schedule='...'` (not `schedule_interval`)
  - [ ] Has `catchup=False` unless historical runs are needed
  - [ ] Includes `start_date=datetime(...)`

- [ ] **SQL Organization**
  - [ ] SQL files in `include/sql/{pipeline_name}/`
  - [ ] One file per operation (stage, transform, load, etc.)
  - [ ] Uses Jinja2 `{{ params.var }}` or Python `.format()`
  - [ ] Multi-statement SQL has `split_statements=True`

- [ ] **Configuration**
  - [ ] Uses Airflow Variables for configuration
  - [ ] Fetches Variables with `deserialize_json=True` and `default_var`
  - [ ] Validates configuration early
  - [ ] Tracks metadata in Variables (e.g., watermarks)

- [ ] **Error Handling**
  - [ ] Validates prerequisites (e.g., watermark for delta)
  - [ ] Raises descriptive exceptions
  - [ ] Includes safety checks (e.g., prevent scheduled full loads)

- [ ] **Logging**
  - [ ] Logs key decisions
  - [ ] Logs SQL before execution
  - [ ] Uses `logging` module (not `print`)

- [ ] **Code Quality**
  - [ ] Follows naming conventions (snake_case)
  - [ ] Uses Hooks for database connections
  - [ ] Uses `os.path.join()` for file paths
  - [ ] Organized imports

- [ ] **Testing**
  - [ ] Passes `test_file_imports`
  - [ ] Passes `test_dag_tags`
  - [ ] Passes `test_dag_retries`
  - [ ] Tested locally with `astro dev start`

- [ ] **Documentation**
  - [ ] Docstrings for `@task` functions
  - [ ] Comments explaining complex logic
  - [ ] README or comments explaining pipeline purpose

---

## Anti-Patterns to Avoid

### ❌ **DON'T DO THIS:**

```python
# ❌ BAD: Inline SQL
task = PythonOperator(
    task_id='query',
    python_callable=lambda: cursor.execute("SELECT * FROM table")
)

# ❌ BAD: No tags
with DAG('my_dag', ...) as dag:  # Missing tags

# ❌ BAD: No retries
with DAG('my_dag', ...) as dag:  # Missing default_args

# ❌ BAD: schedule_interval (Airflow 2 syntax)
with DAG('my_dag', schedule_interval='@daily', ...) as dag:

# ❌ BAD: Hardcoded configuration
load_type = 'full'  # Should be in Airflow Variable

# ❌ BAD: Generic names
@task(task_id='task1')
def process():  # Not descriptive

# ❌ BAD: No error handling
max_date = Variable.get('max_date')  # What if missing?

# ❌ BAD: Using print
print("Processing...")  # Use logging.info()

# ❌ BAD: CamelCase
@task(task_id='ProcessData')  # Use snake_case
```

---

## Questions?

For questions about these standards or the reference implementation:

1. Review `dags/etl_db_to_db.py` (canonical example)
2. Check `CLAUDE.md` for architecture documentation
3. Run `astro dev pytest` to validate your DAG
4. Ask in team channels or create an issue

**Last Updated:** March 2026 | **Airflow Version:** 3.1
