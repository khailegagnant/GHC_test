import pendulum
import os
from datetime import datetime

import pandas as pd
from sqlalchemy import text

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.mysql.hooks.mysql import MySqlHook
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

# confuig here
MYSQL_CONN_ID = "mysql_astro"
TABLES_TO_LOAD = [
    "loyalty_programs", "categories", "brands", "suppliers", "promotions",
    "campaigns", "customers", "stores", "products", "payments", "employees",
    "inventory", "stock_movements", "purchase_orders", "pricing_history",
    "discount_rules", "tax_rules", "sales_transactions", "sales_items",
    "returns", "shipments", "customer_feedback", "store_visits"
]
# paths
DATA_PATH = "/opt/airflow/data/incremental"
NEXT_DAG_ID = "mysql_to_postgres_incremental_load" 

def load_and_transform_data(mysql_conn_id: str, tables: list, data_path: str):
    
    hook = MySqlHook(mysql_conn_id=mysql_conn_id)
    engine = hook.get_sqlalchemy_engine()

    with engine.begin() as conn:
        conn.execute(text("INSERT INTO LOG_time (database_update_time) VALUES (NOW())"))
        result = conn.execute(text("SELECT MAX(database_update_time) FROM LOG_time;"))
        time = result.scalar()

    for tisch in tables:
        print(f'Processing table: {tisch}')
        file_path = os.path.join(data_path, f"{tisch}.csv")
        
        
        try:
            
            table_name = str(file_path).split("/")[-1].split(".")[0]
            possible_null_values = ["N/A", "n/a", "NA", "na", "null", "NULL", "NaN", "nan", "", " ","unknown","None","none","Na","NONE"]
            df = pd.read_csv(file_path, na_values=possible_null_values, keep_default_na=True)

            def clean_date(date_str):
                date_formats = [
                    "%d/%m/%Y", "%d/%m/%y", "%Y-%m-%d", "%y-%m-%d", "%d-%m-%Y", "%d-%m-%y",
                    "%m/%d/%Y", "%m/%d/%y", "%m-%d-%Y", "%m-%d-%y", "%Y/%m/%d", "%y/%m/%d",
                    "%b %d, %Y", "%B %d, %Y", "%d %b %Y", "%d %B %Y", "%b %d %Y", "%B %d %Y",
                    "%d.%m.%Y", "%d.%m.%y", "%Y.%m.%d", "%y.%m.%d", "%d %m %Y", "%d %m %y",
                ]
                if pd.isna(date_str) or str(date_str).strip() == "":
                    return None
                for fmt in date_formats:
                    try:
                        parsed = datetime.strptime(str(date_str).strip(), fmt)
                        return parsed.strftime("%Y-%m-%d")
                    except ValueError:
                        continue
                return None

            date_columns = ['created_at','paid_at','last_updated','valid_from','valid_to']
            for col in df.columns:
                if (col in date_columns) or 'date' in col.lower(): 
                    df[col] = df[col].apply(clean_date)

            df = df.astype(object).where(pd.notnull(df), None)
            df['database_update_time'] = time
            
            df.to_sql(table_name, con=engine, if_exists="append", index=False)
            print(f"🥵🥵🥵🥵🥵 Data from {tisch}.csv cleaned and inserted into MySQL  🙏🏿🙏🏿🙏🏿")

        except FileNotFoundError:
            # ff csv doesn't exist, print and continue
            print(f"INFO: No incremental file found for table '{tisch}' at {file_path}. Skipping.")
            continue


with DAG(
    dag_id="mysql_incremental_data_loader",
    start_date=pendulum.datetime(2025, 8, 8, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["mysql", "pandas", "incremental"],
) as dag:
    
    run_python_etl = PythonOperator(
        task_id="load_incremental_csvs",
        python_callable=load_and_transform_data,
        op_kwargs={
            "mysql_conn_id": MYSQL_CONN_ID,
            "tables": TABLES_TO_LOAD,
            "data_path": DATA_PATH,
        }
    )

    trigger_postgres_loader = TriggerDagRunOperator(
        task_id="trigger_postgres_loader",
        trigger_dag_id=NEXT_DAG_ID,
        wait_for_completion=True,
    )

    run_python_etl >> trigger_postgres_loader