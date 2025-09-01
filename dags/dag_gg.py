

from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.providers.mysql.operators.mysql import MySqlOperator

with DAG(
    dag_id="mysql_connection_test_dag",
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    doc_md="""
    ### MySQL Connection Test DAG

    This DAG tests the connection to the local MySQL container by creating a simple table.
    It is designed to be idempotent, meaning it can be run safely multiple times.
    """,
    tags=["test", "mysql", "example"],
) as dag:
    
    create_test_table = MySqlOperator(
        task_id="create_my_test_table",
        
        # IMPORTANT: This must exactly match the "Connection ID" you
        # created in the Airflow UI for your MySQL connection.
        mysql_conn_id="mysql_astro",
        
        # The SQL to be executed.
        # "CREATE TABLE IF NOT EXISTS" makes this task safe to re-run.
        # If the table already exists, the command does nothing and succeeds.
        sql="""
        CREATE TABLE IF NOT EXISTS my_test_table (
            id INT AUTO_INCREMENT PRIMARY KEY,
            message VARCHAR(255) NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """,
    )