import pendulum
from airflow.operators.bash import BashOperator
from airflow.models.dag import DAG

#####callback function
from utils.teams_notifier import on_success_callback, on_failure_callback

DBT_PROJECT_DIR = "/opt/airflow/dbt/ghc_test" 
DBT_PROFILES_DIR = "/opt/airflow/dbt"

with DAG(
    dag_id="dbt_multi_stage_pipeline",
    start_date=pendulum.datetime(2025, 8, 8, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["dbt", "bash", "layered"],
    
    on_success_callback=on_success_callback,
    on_failure_callback=on_failure_callback,
) as dag:
    
    dbt_run_bronze_to_silver = BashOperator(
        task_id="dbt_run_bronze_to_silver",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --select path:models/from_bronze_to_silver --profiles-dir {DBT_PROFILES_DIR}"
    )

    dbt_test_bronze_to_silver = BashOperator(
        task_id="dbt_test_bronze_to_silver",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test --select path:models/from_bronze_to_silver --profiles-dir {DBT_PROFILES_DIR}"
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt snapshot --profiles-dir {DBT_PROFILES_DIR}"
    )

    dbt_test_snapshot = BashOperator(
        task_id="dbt_test_snapshot",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test --select resource_type:snapshot --profiles-dir {DBT_PROFILES_DIR}"
    )

    dbt_run_silver_to_gold = BashOperator(
        task_id="dbt_run_silver_to_gold",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run --select path:models/from_silver_to_gold --profiles-dir {DBT_PROFILES_DIR}"
    )

    dbt_test_silver_to_gold = BashOperator(
        task_id="dbt_test_silver_to_gold",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test --select path:models/from_silver_to_gold --profiles-dir {DBT_PROFILES_DIR}"
    )

    (
        dbt_run_bronze_to_silver 
        >> dbt_test_bronze_to_silver 
        >> dbt_snapshot 
        >> dbt_test_snapshot
        >> dbt_run_silver_to_gold 
        >> dbt_test_silver_to_gold
    )





# import pendulum
# from airflow.operators.bash import BashOperator
# from airflow.models.dag import DAG

# DBT_PROJECT_DIR = "/opt/airflow/dbt/ghc_test" 
# DBT_PROFILES_DIR = "/opt/airflow/dbt"

# with DAG(
#     dag_id="dbt_multi_stage_pipeline",
#     start_date=pendulum.datetime(2025, 8, 8, tz="UTC"),
#     schedule=None,
#     catchup=False,
#     tags=["dbt", "bash", "layered"],
# ) as dag:
    
#     dbt_run_bronze_to_silver = BashOperator(
#         task_id="dbt_run_bronze_to_silver",
#         bash_command=(
#             f"cd {DBT_PROJECT_DIR} && "
#             f"dbt run --select path:models/from_bronze_to_silver --profiles-dir {DBT_PROFILES_DIR}"
#         ),
#     )

#     dbt_test_bronze_to_silver = BashOperator(
#         task_id="dbt_test_bronze_to_silver",
#         bash_command=(
#             f"cd {DBT_PROJECT_DIR} && "
#             f"dbt test --select path:models/from_bronze_to_silver --profiles-dir {DBT_PROFILES_DIR}"
#         ),
#     )

#     dbt_snapshot = BashOperator(
#         task_id="dbt_snapshot",
#         bash_command=f"cd {DBT_PROJECT_DIR} && dbt snapshot --profiles-dir {DBT_PROFILES_DIR}",
#     )

#     dbt_test_snapshot = BashOperator(
#         task_id="dbt_test_snapshot",
#         bash_command=(
#             f"cd {DBT_PROJECT_DIR} && "
#             f"dbt test --select resource_type:snapshot --profiles-dir {DBT_PROFILES_DIR}"
#         ),
#     )

#     dbt_run_silver_to_gold = BashOperator(
#         task_id="dbt_run_silver_to_gold",
#         bash_command=(
#             f"cd {DBT_PROJECT_DIR} && "
#             f"dbt run --select path:models/from_silver_to_gold --profiles-dir {DBT_PROFILES_DIR}"
#         ),
#     )

#     dbt_test_silver_to_gold = BashOperator(
#         task_id="dbt_test_silver_to_gold",
#         bash_command=(
#             f"cd {DBT_PROJECT_DIR} && "
#             f"dbt test --select path:models/from_silver_to_gold --profiles-dir {DBT_PROFILES_DIR}"
#         ),
#     )

#     (
#         dbt_run_bronze_to_silver 
#         >> dbt_test_bronze_to_silver 
#         >> dbt_snapshot 
#         >> dbt_test_snapshot
#         >> dbt_run_silver_to_gold 
#         >> dbt_test_silver_to_gold
#     )

