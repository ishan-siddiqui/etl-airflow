"""
MongoDB → ClickHouse ETL Pipeline
==================================

Data Flow:
    MongoDB Collection (documents)
        ↓ Phase 1: EXTRACT (aggregation pipeline)
    Python Objects (flattened)
        ↓ Phase 2: STAGE (Parquet → ClickHouse)
    ClickHouse Staging Table
        ↓ Phase 3: TRANSFORM (add ETL metadata)
    ClickHouse Temp Table
        ↓ Phase 4: LOAD (CDC or full)
    ClickHouse Data Model (ReplacingMergeTree)

POC Collection: changejar.renewals

Load Types:
    - full: Complete reload (manually triggered only)
    - delta: Incremental based on updatedAt watermark

Configuration Variable: mongo_clickhouse_config
Example:
    {
        "load_type": "full",
        "collections": ["renewals"],
        "batch_size": 50000,
        "mongodb_database": "changejar",
        "clickhouse_database": "analytics",
        "clickhouse_host": "localhost",
        "clickhouse_port": 9000
    }
"""

import os
import logging
from datetime import datetime

import pandas as pd
from dateutil import parser

from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.mongo.hooks.mongo import MongoHook
from clickhouse_driver import Client

# Source collections to process
source_collections = ['renewals']

# Default arguments following DAG standards
default_args = {
    'retries': 2,
}

with DAG(
    'mongo_to_clickhouse',
    start_date=datetime(2025, 1, 1),
    schedule='@daily',
    catchup=False,
    tags=['etl', 'mongodb', 'clickhouse', 'production'],
    default_args=default_args,
    template_searchpath=os.path.join(os.getcwd(), 'include', 'sql', 'mongo_clickhouse'),
    description='ETL pipeline from MongoDB to ClickHouse with SCD Type 2 support'
) as dag:

    @task(multiple_outputs=True)
    def get_dag_config(**context):
        """
        Fetch and validate runtime configuration from Airflow Variable

        Returns:
            dict: Configuration with load_type, collections, batch_size, etc.

        Raises:
            ValueError: If configuration is invalid or full load is scheduled
        """
        config = Variable.get(
            'mongo_clickhouse_config',
            deserialize_json=True,
            default_var={}
        )

        load_type = config.get('load_type')

        # Safety: prevent scheduled full loads (must be manual)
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
        logging.info(f"Load type: {load_type}")
        logging.info(f"Collections: {config.get('collections', [])}")

        return config

    @task
    def extract_mongo(collection: str, config: dict):
        """
        Extract from MongoDB using aggregation pipeline

        Args:
            collection: MongoDB collection name
            config: Runtime configuration dict

        Returns:
            int: Number of documents extracted

        Process:
            1. Connect to MongoDB
            2. Build query filter (full vs delta)
            3. Run aggregation pipeline (server-side transformation)
            4. Convert to DataFrame
            5. Save as Parquet file
        """
        mongo_hook = MongoHook(mongo_conn_id='mongodb')

        mongo_collection = mongo_hook.get_collection(
            collection,
            config.get('mongodb_database', 'changejar')
        )

        # Build query filter based on load type
        if config['load_type'] == 'full':
            query_filter = {}
            logging.info(f"Full load: extracting all documents from {collection}")
        else:
            # Delta load - use watermark
            watermark_key = f'{collection}_max_timestamp'
            max_timestamp = Variable.get(watermark_key, default_var=None)

            if not max_timestamp:
                raise ValueError(
                    f"Watermark not found for {collection}! "
                    f"Variable '{watermark_key}' does not exist. "
                    "Run full load first. Aborting..."
                )

            watermark_dt = parser.parse(max_timestamp)
            query_filter = {"updatedAt": {"$gt": watermark_dt}}
            logging.info(f"Delta load from {max_timestamp}")

        # Aggregation pipeline (server-side transformation)
        # Flattens nested fields and converts types
        # Use $ifNull to handle missing fields (provide defaults)
        pipeline = [
            {"$match": query_filter},
            {"$project": {
                "_id": {"$toString": "$_id"},  # ObjectId → String
                "orderId": {"$ifNull": ["$orderId", ""]},
                "status": {"$ifNull": ["$status", "UNKNOWN"]},
                "userId": {"$toString": {"$ifNull": ["$userId", ""]}},  # ObjectId → String
                "subsId": {"$ifNull": ["$subsId", ""]},
                "subscriptionType": {"$ifNull": ["$subscriptionType", "UNKNOWN"]},
                "createdAt": {"$ifNull": ["$createdAt", None]},
                "updatedAt": {"$ifNull": ["$updatedAt", None]}
            }},
            {"$sort": {"updatedAt": 1}}  # Ascending for watermark tracking
        ]

        documents = list(mongo_collection.aggregate(pipeline))

        logging.info(f"Extracted {len(documents)} documents from {collection}")

        if not documents:
            logging.warning(f"No documents extracted from {collection}")
            return 0

        # Convert to DataFrame
        df = pd.DataFrame(documents)

        # Type conversions
        df['createdAt'] = pd.to_datetime(df['createdAt'])
        df['updatedAt'] = pd.to_datetime(df['updatedAt'])

        # Handle nulls with defaults
        df['subsId'] = df['subsId'].fillna('')
        df['subscriptionType'] = df['subscriptionType'].fillna('UNKNOWN')

        # Save as Parquet (columnar format, 10x compression vs CSV)
        output_file = os.path.join(
            os.getcwd(), 'include', 'data', f'{collection}.parquet'
        )
        df.to_parquet(
            output_file,
            index=False,
            engine='pyarrow',
            compression='snappy'
        )

        logging.info(f"Saved {len(df)} rows to {output_file}")
        logging.info(f"File size: {os.path.getsize(output_file) / 1024 / 1024:.2f} MB")

        return len(documents)

    @task
    def stage_to_clickhouse(collection: str, config: dict):
        """
        Load Parquet file to ClickHouse staging table

        Args:
            collection: Collection name (maps to staging table)
            config: Runtime configuration dict

        Process:
            1. Read Parquet file
            2. Connect to ClickHouse
            3. Truncate staging table (full load only)
            4. Batch insert data
        """
        # ClickHouse connection
        client = Client(
            host=config.get('clickhouse_host', 'localhost'),
            port=config.get('clickhouse_port', 9000),
            user=config.get('clickhouse_user', 'default'),
            password=config.get('clickhouse_password', ''),
            database=config.get('clickhouse_database', 'analytics')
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

        logging.info(f"Read {len(df)} rows from Parquet")

        # Truncate staging table for full load
        if config['load_type'] == 'full':
            client.execute(f'TRUNCATE TABLE staging.{collection}')
            logging.info(f"Truncated staging.{collection}")

        # Replace None/NaN with empty strings for string columns
        string_columns = ['_id', 'orderId', 'status', 'userId', 'subsId', 'subscriptionType']
        for col in string_columns:
            if col in df.columns:
                df[col] = df[col].fillna('')

        # Replace NaT with epoch for datetime columns
        datetime_columns = ['createdAt', 'updatedAt']
        for col in datetime_columns:
            if col in df.columns:
                # Replace NaT with a default datetime (epoch)
                df[col] = df[col].fillna(pd.Timestamp('1970-01-01'))

        # CRITICAL: Reorder columns to match INSERT statement order
        column_order = ['_id', 'orderId', 'status', 'userId', 'subsId', 'subscriptionType', 'createdAt', 'updatedAt']
        df = df[column_order]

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

        logging.info(f"Total staged: {total_inserted} rows to staging.{collection}")

    @task
    def setup_clickhouse_tables(config: dict):
        """
        Create ClickHouse databases and tables if they don't exist

        Args:
            config: Runtime configuration dict

        Process:
            1. Read create_tables.sql
            2. Execute DDL statements
        """
        client = Client(
            host=config.get('clickhouse_host', 'localhost'),
            port=config.get('clickhouse_port', 9000),
            user=config.get('clickhouse_user', 'default'),
            password=config.get('clickhouse_password', ''),
            database='default'  # Connect to default database for DDL
        )

        # Read SQL file
        sql_file = os.path.join(
            os.getcwd(), 'include', 'sql', 'mongo_clickhouse', 'create_tables.sql'
        )

        logging.info(f"Reading SQL file: {sql_file}")
        with open(sql_file, 'r') as f:
            sql_content = f.read()

        # Remove comments and split by semicolon
        lines = [line for line in sql_content.split('\n') if line.strip() and not line.strip().startswith('--')]
        clean_sql = '\n'.join(lines)

        # Split by semicolon
        statements = [stmt.strip() for stmt in clean_sql.split(';') if stmt.strip()]

        logging.info(f"Found {len(statements)} SQL statements to execute")

        for idx, statement in enumerate(statements, 1):
            try:
                logging.info(f"[{idx}/{len(statements)}] Executing: {statement[:80]}...")
                client.execute(statement)
                logging.info(f"[{idx}/{len(statements)}] ✓ Success")
            except Exception as e:
                logging.error(f"[{idx}/{len(statements)}] ✗ Failed: {e}")
                raise

        logging.info("ClickHouse tables created successfully")

    @task
    def collect_metadata(collection: str, config: dict):
        """
        Track max timestamp for incremental loads

        Args:
            collection: Collection name
            config: Runtime configuration dict

        Process:
            1. Query max updatedAt from staging table
            2. Store in Airflow Variable: {collection}_max_timestamp
        """
        client = Client(
            host=config.get('clickhouse_host', 'localhost'),
            port=config.get('clickhouse_port', 9000),
            user=config.get('clickhouse_user', 'default'),
            password=config.get('clickhouse_password', ''),
            database=config.get('clickhouse_database', 'analytics')
        )

        # Get max updatedAt from staging
        result = client.execute(
            f'SELECT max(updatedAt) FROM staging.{collection}'
        )

        max_timestamp = result[0][0]

        if max_timestamp:
            timestamp_str = max_timestamp.isoformat()
            watermark_key = f'{collection}_max_timestamp'
            Variable.set(watermark_key, timestamp_str)
            logging.info(f"Updated watermark {watermark_key}: {timestamp_str}")
        else:
            logging.warning("No data in staging, watermark not updated")

    @task
    def execute_clickhouse_sql(sql_file: str, config: dict, task_description: str):
        """
        Execute SQL file against ClickHouse

        Args:
            sql_file: SQL filename in mongo_clickhouse folder
            config: Runtime configuration dict
            task_description: Description for logging

        Process:
            1. Read SQL file
            2. Execute against ClickHouse
        """
        client = Client(
            host=config.get('clickhouse_host', 'localhost'),
            port=config.get('clickhouse_port', 9000),
            user=config.get('clickhouse_user', 'default'),
            password=config.get('clickhouse_password', ''),
            database='default'
        )

        # Read SQL file
        sql_path = os.path.join(
            os.getcwd(), 'include', 'sql', 'mongo_clickhouse', sql_file
        )

        logging.info(f"{task_description}: Reading {sql_file}")
        with open(sql_path, 'r') as f:
            sql_content = f.read()

        # Remove comments and split by semicolon
        lines = [line for line in sql_content.split('\n') if line.strip() and not line.strip().startswith('--')]
        clean_sql = '\n'.join(lines)
        statements = [stmt.strip() for stmt in clean_sql.split(';') if stmt.strip()]

        logging.info(f"{task_description}: Executing {len(statements)} SQL statement(s)")

        for idx, statement in enumerate(statements, 1):
            logging.info(f"[{idx}/{len(statements)}] Executing...")
            client.execute(statement)
            logging.info(f"[{idx}/{len(statements)}] ✓ Success")

        logging.info(f"{task_description}: Completed successfully")

    @task.branch
    def choose_load_path(config: dict):
        """
        Route to full or delta load path based on load_type

        Args:
            config: Runtime configuration dict

        Returns:
            list: Task IDs to execute next
        """
        if config['load_type'] == 'full':
            logging.info("Routing to full load path")
            return ['full_transform', 'full_load']
        elif config['load_type'] == 'delta':
            logging.info("Routing to delta load path")
            return ['delta_transform', 'cdc_load']

    # Configuration task
    config = get_dag_config()

    # Setup task - create ClickHouse tables
    setup_tables = setup_clickhouse_tables(config)

    # Transform and load tasks
    full_transform = execute_clickhouse_sql.override(task_id='full_transform')(
        sql_file='renewals_transform.sql',
        config=config,
        task_description='Full Load Transform'
    )

    full_load = execute_clickhouse_sql.override(task_id='full_load')(
        sql_file='full_load.sql',
        config=config,
        task_description='Full Load to Data Model'
    )

    delta_transform = execute_clickhouse_sql.override(task_id='delta_transform')(
        sql_file='renewals_transform_delta.sql',
        config=config,
        task_description='Delta Load Transform'
    )

    cdc_load = execute_clickhouse_sql.override(task_id='cdc_load')(
        sql_file='cdc_load.sql',
        config=config,
        task_description='CDC Load to Data Model'
    )

    # Branching task
    branch_task = choose_load_path(config)

    # Dynamic task generation for each collection
    for collection in source_collections:
        extract_task = extract_mongo(collection, config)
        stage_task = stage_to_clickhouse(collection, config)
        metadata_task = collect_metadata(collection, config)

        # Task dependencies
        # Setup → Extract → Stage → Metadata → Branch → Transform → Load
        (
            setup_tables >>
            extract_task >>
            stage_task >>
            metadata_task >>
            branch_task
        )

    # Branch paths
    branch_task >> full_transform >> full_load
    branch_task >> delta_transform >> cdc_load
