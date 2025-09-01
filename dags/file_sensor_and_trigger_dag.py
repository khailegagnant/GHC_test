import pendulum
import os
import shutil
from datetime import datetime

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sensors.filesystem import FileSensor


INCREMENTAL_WATCH_DIR = "/opt/airflow/data/incremental"
PROCESSED_DIR = "/opt/airflow/data/incremental_processed"
TARGET_DAG_ID = "mysql_incremental_data_loader"



def archive_processed_files(watch_dir: str, processed_dir: str):

    
    
    
    os.makedirs(processed_dir, exist_ok=True)
    
    files_to_move = [f for f in os.listdir(watch_dir) if os.path.isfile(os.path.join(watch_dir, f))]
    
    if not files_to_move:
        print("No files found to archive.")
        return

    for filename in files_to_move:
        source_path = os.path.join(watch_dir, filename)
        
        # make the new filename::::::"customers_20250822-103000.csv"
        timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        base_name, extension = os.path.splitext(filename)
        new_filename = f"{base_name}_{timestamp}{extension}"
        destination_path = os.path.join(processed_dir, new_filename)
        
        print(f"Moving {source_path} to {destination_path}")
        shutil.move(source_path, destination_path)
        
    


\
with DAG(
    dag_id="file_sensor_and_trigger_dag",
    start_date=pendulum.datetime(2025, 8, 8, tz="UTC"),

    schedule="0 2 * * *",      ##"@hourly",
    catchup=False,
    tags=["sensor", "automation"],
) as dag:
    

    wait_for_file = FileSensor(
        task_id="wait_for_incremental_file",
        filepath=INCREMENTAL_WATCH_DIR,
        fs_conn_id="fs_default",
        poke_interval=30,       
        timeout=40,          
        soft_fail=True, # true to skip
    )


    trigger_loader_dag = TriggerDagRunOperator(
        task_id="trigger_mysql_loader_dag",
        trigger_dag_id=TARGET_DAG_ID,
        wait_for_completion=True,
    )
    
#    move and rename the processed files
    
    archive_files_task = PythonOperator(
        task_id="archive_processed_files",
        python_callable=archive_processed_files,
        op_kwargs={
            "watch_dir": INCREMENTAL_WATCH_DIR,
            "processed_dir": PROCESSED_DIR,
        },
    )

 
    wait_for_file >> trigger_loader_dag >> archive_files_task