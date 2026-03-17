# DAG Development Quick Reference

**📘 Full Documentation:** See `DAG_STANDARDS.md`

---

## Essential Template

```python
import os
from datetime import datetime
from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

with DAG(
    'my_pipeline_name',                                          # snake_case
    start_date=datetime(2023, 1, 1),                            # ✅ REQUIRED
    schedule='@daily',                                           # ✅ Use 'schedule' not 'schedule_interval'
    catchup=False,                                               # ✅ Recommended
    tags=['etl', 'production', 'postgres'],                     # ✅ REQUIRED (min 2)
    default_args={'retries': 2},                                # ✅ REQUIRED (≥2)
    template_searchpath=os.path.join(os.getcwd(), 'include', 'sql', 'my_pipeline')
) as dag:

    @task(multiple_outputs=True)
    def get_config(**context):
        """Fetch and validate configuration"""
        config = Variable.get('my_config', deserialize_json=True, default_var={})
        # Validate here
        return config

    @task
    def process_data(table: str, config: dict):
        """Main processing logic"""
        # Implementation
        pass

    # Task dependencies
    config = get_config()
    process_data('customers', config)
```

---

## Folder Structure

```
dags/
  └── my_pipeline.py                    # Your DAG

include/
  ├── sql/
  │   └── my_pipeline/                  # Create pipeline folder
  │       ├── stage.sql                 # 1. Load to staging
  │       ├── transform.sql             # 2. Transform
  │       └── load.sql                  # 3. Load to target
  │
  ├── operators/
  │   └── my_operators.py               # Custom operators
  │
  └── data/
      └── *.csv                          # Temporary files
```

---

## Naming Cheat Sheet

| Type | Pattern | Example |
|------|---------|---------|
| **DAG Name** | `source_to_target` | `postgres_to_snowflake` |
| **Task ID** | `entity_action` | `customer_extract` |
| **SQL File** | `operation.sql` | `stage.sql`, `cdc_load.sql` |
| **Variable** | `entity_attribute` | `customer_max_updated` |
| **Function** | `action_entity` | `extract_customer` |

**Rule:** Always use `snake_case`

---

## SQL Patterns

### Pattern 1: Jinja2 with SQLExecuteQueryOperator

**SQL File:** `stage.sql`
```sql
truncate table stage.{{ params.table_name }};

COPY INTO stage.{{ params.table_name }}
FROM @ext_stage/{{ params.table_name }}.csv;
```

**Python:**
```python
SQLExecuteQueryOperator(
    task_id='stage',
    conn_id='snowflake',
    sql='stage.sql',
    split_statements=True,
    params={"table_name": "customers"}
)
```

### Pattern 2: Python .format() with Hooks

**SQL File:** `get_max.sql`
```sql
select max(updated_at) from stage.{table}
```

**Python:**
```python
with open('include/sql/get_max.sql', 'r') as f:
    sql = f.read()
sql = sql.format(table='customers')
result = hook.run(sql, handler=lambda rs: rs.fetchall()[0][0])
```

---

## Common Operators

```python
# SQL Execution
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

SQLExecuteQueryOperator(
    task_id='transform',
    conn_id='snowflake',
    sql='transform.sql',
    split_statements=True,         # For multi-statement SQL
    params={"table": "customers"}  # Jinja2 params
)

# Database Hooks
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.mongo.hooks.mongo import MongoHook

pg_hook = PostgresHook(postgres_conn_id='postgres')
sf_hook = SnowflakeHook(snowflake_conn_id='snowflake')

# File Transfer
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

s3_hook = S3Hook(aws_conn_id='aws')
s3_hook.load_file(filename='data.csv', key='path/data.csv', bucket_name='mybucket')
```

---

## Configuration Pattern

**Set Variable (JSON):**
```json
{
  "load_type": "delta",
  "source_tables": ["customer", "order", "product"],
  "batch_size": 1000
}
```

**Fetch in DAG:**
```python
@task
def get_config(**context):
    config = Variable.get('pipeline_config', deserialize_json=True, default_var={})

    # Validate
    if config.get('load_type') not in ['full', 'delta']:
        raise ValueError("Invalid load_type")

    return config
```

---

## Branching Pattern

```python
@task.branch
def choose_path(load_type: str):
    if load_type == 'full':
        return ['full_transform', 'full_load']
    else:
        return ['delta_transform', 'cdc_load']

config = get_config()
branch = choose_path(config['load_type'])
branch >> [full_tasks, delta_tasks]
```

---

## Metadata Tracking

```python
@task
def track_watermark(table: str):
    """Store max timestamp for incremental loads"""
    hook = SnowflakeHook(snowflake_conn_id='snowflake')

    sql = f"select max(updated_at) from stage.{table}"
    max_date = hook.run(sql, handler=lambda rs: rs.fetchall()[0][0])

    if max_date:
        Variable.set(
            f'{table}_max_updated',
            max_date.strftime('%Y-%m-%d %H:%M:%S.%f')
        )
```

---

## Testing Checklist

```bash
# Run all tests
astro dev pytest tests/dags/test_dag_integrity.py

# Test specific DAG
astro dev pytest tests/dags/test_dag_integrity.py --args "-k my_dag_name"
```

**Your DAG must pass:**
- ✅ Import test (no syntax errors)
- ✅ Tags test (has tags)
- ✅ Retries test (has retries ≥ 2)

---

## Common Mistakes

| ❌ Don't | ✅ Do |
|---------|-------|
| `schedule_interval='@daily'` | `schedule='@daily'` |
| `task_id='Task1'` | `task_id='extract_customer'` |
| `print("message")` | `logging.info("message")` |
| No tags | `tags=['etl', 'production']` |
| No retries | `default_args={'retries': 2}` |
| SQL in Python code | SQL in `.sql` files |
| Hardcoded config | Airflow Variables |

---

## Safety Patterns

```python
# Prevent scheduled full loads
if context['dag_run'].run_type == "scheduled" and load_type == 'full':
    raise ValueError("Full run must be manual!")

# Validate prerequisites
if load_type == 'delta':
    watermark = Variable.get(f'{table}_max_updated')
    if not watermark:
        raise ValueError("Run full load first!")

# Descriptive errors
raise ValueError(f"Invalid load_type '{load_type}'. Must be 'full' or 'delta'.")
```

---

## Dynamic Task Generation

```python
tables = ['customer', 'order', 'product']

for table in tables:
    @task(task_id=f'{table}_process')
    def process(table_name: str):
        # Logic here
        pass

    process_task = process(table)
```

---

## Logging Best Practices

```python
import logging

logging.info(f"Starting {operation} for {table}")
logging.info(f"Load type: {load_type}")
logging.info(f"Executing SQL: {sql}")
logging.error(f"Failed to process {table}: {error}")
```

---

## File Path Handling

```python
# ✅ Cross-platform compatible
import os

sql_path = os.path.join(os.getcwd(), 'include', 'sql', 'my_pipeline', 'stage.sql')
csv_path = os.path.join(os.getcwd(), 'include', 'data', f'{table}.csv')

# Read SQL file
with open(sql_path, 'r') as f:
    sql = f.read()
```

---

## Connection Names

Standard connection IDs in this project:

- `postgres` - PostgreSQL source
- `snowflake` - Snowflake warehouse
- `aws` - AWS S3
- `mysql` - MySQL databases
- `mongo` - MongoDB databases

**Usage:**
```python
PostgresHook(postgres_conn_id='postgres')
SnowflakeHook(snowflake_conn_id='snowflake')
S3Hook(aws_conn_id='aws')
```

---

## Git Workflow

```bash
# Before committing
astro dev pytest tests/dags/test_dag_integrity.py

# Check your changes
git status
git diff

# Commit
git add dags/my_dag.py include/sql/my_pipeline/*.sql
git commit -m "Add my_pipeline DAG

- Implements X to Y data sync
- Full and incremental load support
- SCD Type 2 for dimension table
"
```

---

## Need Help?

1. 📘 Read `DAG_STANDARDS.md` for detailed explanations
2. 👀 Check `dags/etl_db_to_db.py` for reference implementation
3. 📖 See `CLAUDE.md` for architecture overview
4. ✅ Run tests to validate your DAG

**Airflow UI:** http://localhost:8080 (when running `astro dev start`)
