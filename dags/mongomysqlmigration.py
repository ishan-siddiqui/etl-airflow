from airflow import DAG
from airflow.models import Variable
from airflow.decorators import task
from airflow.providers.mongo.hooks.mongo import MongoHook
from airflow.providers.mysql.hooks.mysql import MySqlHook
from datetime import datetime

@task
def transfer_data(table):
    mongo_conn = MongoHook(conn_id='mongo_default')
    mysql_conn = MySqlHook(mysql_conn_id='mysql_default')

    # Fetch data from MongoDB
    collection = mongo_conn.get_collection(table, 'db_name')
    data = list(collection.find())

    # Insert data into MySQL
    for document in data:
        query = f"INSERT INTO {table} (column1, column2) VALUES (%s, %s)"
        mysql_conn.run(query, parameters=(document['field1'], document['field2']))


with DAG('mongo_to_mysql',
        start_date=datetime(2022, 1, 1),
        schedule='@daily',
        tags=['migration', 'mongodb', 'mysql']) as dag:

    # Define your tables here
    tables = ['table1', 'table2', 'table3']

    for table in tables:
        transfer_task = transfer_data(table)