import pendulum
import pandas as pd
from sqlalchemy import text, TIMESTAMP, String
from datetime import datetime 
import time
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.exceptions import AirflowSkipException
from utils.teams_notifier import on_success_callback, on_failure_callback



MYSQL_CONN_ID = "mysql_astro"
PG_CONN_ID = "local_postgres"
PG_TARGET_SCHEMA = "bronze"
DBT_DAG_ID_TO_TRIGGER = "dbt_multi_stage_pipeline"
TABLES_TO_SYNC = [
    "LOG_time", "categories", "brands", "suppliers", "loyalty_programs", "stores",
    "payments", "promotions", "campaigns", "customers", "employees", "products",
    "sales_transactions", "sales_items", "inventory", "stock_movements",
    "purchase_orders", "shipments", "returns", "customer_feedback", "store_visits",
    "pricing_history", "discount_rules", "tax_rules"
]

def mysql_to_postgres_cdc_corrected(mysql_conn_id: str, pg_conn_id: str, tables: list, pg_schema: str):
    start =  time.time()
    mysql_hook = MySqlHook(mysql_conn_id=mysql_conn_id)
    pg_hook = PostgresHook(postgres_conn_id=pg_conn_id)
    mysql_engine = mysql_hook.get_sqlalchemy_engine()
    pg_engine = pg_hook.get_sqlalchemy_engine()

    with mysql_engine.connect() as mysql_connection:
        # get min and max
        min_time_query = text("SELECT MAX(database_update_time) FROM LOG_time WHERE transferred_to_postgres = TRUE")
        min_time = mysql_connection.execute(min_time_query).scalar()
        
        if min_time is None:
            min_time = datetime(1970, 1, 1)

        max_time_query = text("SELECT MAX(database_update_time) FROM LOG_time")
        max_time = mysql_connection.execute(max_time_query).scalar()
        
        if max_time is None or max_time <= min_time:
            raise AirflowSkipException("no new data found ")
        

    # with mysql_engine.connect() as mysql_connection:
        with pg_engine.connect() as pg_connection:
            for table in tables:
                
                sql_query = text(f"""
                    SELECT * FROM `{table}` 
                    WHERE database_update_time > :min_time 
                    AND database_update_time <= :max_time
                """)
                
                results = mysql_connection.execution_options(stream_results=True).execute(sql_query, {"min_time": min_time, "max_time": max_time})
                #transformation first to string
                total_rows_transferred = 0
                while True:
                    rows = results.fetchmany(20000)
                    if not rows:
                        break
                    
                    chunk = pd.DataFrame(rows, columns=results.keys())
                    total_rows_transferred += len(chunk)
                    
                    chunk = chunk.astype(object).where(pd.notnull(chunk), None)
                    dtype_mapping = {}
                    if table != "LOG_time":
                        for col in chunk.columns:
                            if col == "database_update_time":
                                dtype_mapping[col] = TIMESTAMP()
                            else:
                                dtype_mapping[col] = String()
                    else:
                        dtype_mapping = None

                    chunk.to_sql(
                        table,
                        con=pg_connection,
                        if_exists='append',
                        index=False,
                        dtype=dtype_mapping,
                        schema=pg_schema,
                        method='multi'
                    )

                if total_rows_transferred > 0:
                    print(f"transferred {total_rows_transferred} rows for table {table}")
                else:
                    print(f"no new data for table {table}")                
                

    # update LOG_time flag
    # with mysql_engine.connect() as conn:
        update_query = text("""
            UPDATE LOG_time 
            SET transferred_to_postgres = TRUE 
            WHERE database_update_time > :min_time 
            AND database_update_time <= :max_time
        """)
        mysql_connection.execute(update_query, {"min_time": min_time, "max_time": max_time})

    end = time.time()
    print(f"🕖🕖🕖🕖 total {end- start} seconds to load")
    


with DAG(
    dag_id="mysql_to_postgres_incremental_load",
    start_date=pendulum.datetime(2025, 8, 7, tz="UTC"),
    schedule="0 14 * * *",
    catchup=False,
    tags=["mysql", "postgres", "cdc"],
    on_success_callback=on_success_callback,
    on_failure_callback=on_failure_callback,
) as dag:

    run_mysql_to_pg_etl = PythonOperator(
        task_id="run_mysql_to_postgres_etl",
        python_callable=mysql_to_postgres_cdc_corrected,
        op_kwargs={
            "mysql_conn_id": MYSQL_CONN_ID,
            "pg_conn_id": PG_CONN_ID,
            "tables": TABLES_TO_SYNC,
            "pg_schema": PG_TARGET_SCHEMA,
        }
    )

    trigger_dbt_dag = TriggerDagRunOperator(
        task_id="trigger_dbt_dag",
        trigger_dag_id=DBT_DAG_ID_TO_TRIGGER,
        wait_for_completion=True,
    )
    
    run_mysql_to_pg_etl >> trigger_dbt_dag


































# import pendulum
# import pandas as pd
# from sqlalchemy import text
# from sqlalchemy.types import TIMESTAMP, String

# from airflow.models.dag import DAG
# from airflow.operators.python import PythonOperator
# from airflow.operators.trigger_dagrun import TriggerDagRunOperator
# from airflow.providers.mysql.hooks.mysql import MySqlHook
# from airflow.providers.postgres.hooks.postgres import PostgresHook

# # Import the reusable notifier functions
# from utils.teams_notifier import on_success_callback, on_failure_callback

# MYSQL_CONN_ID = "mysql_astro"
# PG_CONN_ID = "rds_postgres"
# PG_TARGET_SCHEMA = "bronze"
# DBT_DAG_ID_TO_TRIGGER = "dbt_multi_stage_pipeline"
# TABLES_TO_SYNC = [
#     "LOG_time", "categories", "brands", "suppliers", "loyalty_programs", "stores",
#     "payments", "promotions", "campaigns", "customers", "employees", "products",
#     "sales_transactions", "sales_items", "inventory", "stock_movements",
#     "purchase_orders", "shipments", "returns", "customer_feedback", "store_visits",
#     "pricing_history", "discount_rules", "tax_rules"
# ]

# def mysql_to_postgres_cdc(mysql_conn_id: str, pg_conn_id: str, tables: list, pg_schema: str):
#     mysql_hook = MySqlHook(mysql_conn_id=mysql_conn_id)
#     pg_hook = PostgresHook(postgres_conn_id=pg_conn_id)
#     mysql_engine = mysql_hook.get_sqlalchemy_engine()
#     pg_engine = pg_hook.get_sqlalchemy_engine()

#     with mysql_engine.connect() as conn:
#         max_time = conn.execute(text("SELECT MAX(database_update_time) FROM LOG_time")).scalar()

#     with mysql_engine.connect() as mysql_connection:
#         with pg_engine.connect() as pg_connection:
#             for table in tables:
#                 sql_query = text(f"SELECT * FROM `{table}` WHERE database_update_time = :max_time")
                
#                 results = mysql_connection.execution_options(stream_results=True).execute(sql_query, {"max_time": max_time})
                
#                 total_rows_transferred = 0
#                 while True:
#                     rows = results.fetchmany(50000)
#                     if not rows:
#                         break
                    
#                     chunk = pd.DataFrame(rows, columns=results.keys())
#                     total_rows_transferred += len(chunk)

#                     chunk = chunk.astype(object).where(pd.notnull(chunk), None)
#                     dtype_mapping = {}
#                     if table != "LOG_time":
#                         for col in chunk.columns:
#                             if col == "database_update_time":
#                                 dtype_mapping[col] = TIMESTAMP()
#                             else:
#                                 dtype_mapping[col] = String()
#                     else:
#                         dtype_mapping = None

#                     chunk.to_sql(
#                         table,
#                         con=pg_connection,
#                         if_exists='append',
#                         index=False,
#                         dtype=dtype_mapping,
#                         schema=pg_schema,
#                         method='multi'
#                     )

#                 if total_rows_transferred > 0:
#                     print(f"transferred {total_rows_transferred} rows for table {table}")
#                 else:
#                     print(f"no new data for table {table}")

# with DAG(
#     dag_id="mysql_to_postgres_incremental_load",
#     start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
#     schedule=None,
#     catchup=False,
#     tags=["mysql", "postgres", "cdc"],

#     on_success_callback=on_success_callback,
#     on_failure_callback=on_failure_callback,
# ) as dag:

#     run_mysql_to_pg_etl = PythonOperator(
#         task_id="run_mysql_to_postgres_etl",
#         python_callable=mysql_to_postgres_cdc,
#         op_kwargs={
#             "mysql_conn_id": MYSQL_CONN_ID,
#             "pg_conn_id": PG_CONN_ID,
#             "tables": TABLES_TO_SYNC,
#             "pg_schema": PG_TARGET_SCHEMA,
#         }
#     )

#     trigger_dbt_dag = TriggerDagRunOperator(
#         task_id="trigger_dbt_dag",
#         trigger_dag_id=DBT_DAG_ID_TO_TRIGGER,
#         wait_for_completion=True,
#     )
    
#     run_mysql_to_pg_etl >> trigger_dbt_dag


