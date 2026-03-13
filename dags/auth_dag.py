from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.hooks.base import BaseHook
import pendulum
import os
import subprocess
from kaggle.api.kaggle_api_extended import KaggleApi
from snowflake.connector import connect
import yaml
from pathlib import Path

# -------------------
# FUNCTIONS
# -------------------

def kaggle_auth_from_conn():
    """
    Authenticate Kaggle using Airflow connection 'kaggle_conn'.
    """
    conn = BaseHook.get_connection("kaggle_conn")
    os.environ["KAGGLE_USERNAME"] = conn.login
    os.environ["KAGGLE_KEY"] = conn.password

    api = KaggleApi()
    api.authenticate()
    print("Kaggle authenticated ✅")


def snowflake_auth_from_conn():
    """
    Test Snowflake connection using Airflow connection 'snowflake_conn'.
    """
    conn = BaseHook.get_connection("snowflake_conn3")
    extra = conn.extra_dejson

    # Connect to Snowflake
    sf_conn = connect(
        user=conn.login,
        password=conn.password,
        account=extra.get("account"),
        warehouse=extra.get("warehouse"),
        database=extra.get("database"),
        schema=extra.get("schema"),
        role=extra.get("role")
    )
    sf_conn.close()
    print("Snowflake connected ✅")


def generate_dbt_profiles_from_conn():
    """
    Dynamically generate ~/.dbt/profiles.yml from Snowflake connection.
    """
    conn_id="snowflake_conn3",
    conn = BaseHook.get_connection("snowflake_conn3")
    extra = conn.extra_dejson

    profiles_content = {
        'my_dbt_project': {
            'target': 'dev',
            'outputs': {
                'dev': {
                    'type': 'snowflake',
                    'account': extra.get("account"),
                    'user': conn.login,
                    'password': conn.password,
                    'role': extra.get("role"),
                    'database': extra.get("database"),
                    'warehouse': extra.get("warehouse"),
                    'schema': extra.get("schema"),
                    'threads': 4,
                }
            }
        }
    }

    dbt_dir = Path.home() / ".dbt"
    dbt_dir.mkdir(exist_ok=True)
    profile_file = dbt_dir / "profiles.yml"

    with open(profile_file, "w") as f:
        yaml.safe_dump(profiles_content, f, default_flow_style=False)

    print(f"dbt profiles.yml generated at {profile_file} ✅")


# def run_dbt():
#     """
#     Run dbt from the project folder.
#     Assumes ~/.dbt/profiles.yml is already set.
#     """
#     subprocess.run(
#         ['dbt', 'run', '--profiles-dir', str(Path.home() / ".dbt")],
#         cwd='/Users/sameer/airflow/dags/my_dbt_project',
#         check=True
#     )
#     print("DBT run completed ✅")


# -------------------
# DAG
# -------------------

with DAG(
    dag_id='dag_auth_connections',
    start_date=pendulum.datetime(2026, 2, 13, tz="UTC"),
    #schedule= @hourly, 
    schedule= '17 0 * * *', 
    catchup=False,
    tags=['auth'],
) as dag:

    task_kaggle_auth = PythonOperator(
        task_id='kaggle_auth',
        python_callable=kaggle_auth_from_conn
    )

    task_snowflake_auth = PythonOperator(
        task_id='snowflake_auth',
        python_callable=snowflake_auth_from_conn
    )

    task_generate_profiles = PythonOperator(
        task_id='generate_dbt_profiles',
        python_callable=generate_dbt_profiles_from_conn
    )

    # task_dbt_run = PythonOperator(
    #     task_id='run_dbt',
    #     python_callable=run_dbt
    # )

    trigger_download_dag = TriggerDagRunOperator(
        task_id="trigger_data_download",
        trigger_dag_id="end_to_end_ai_productivity_pipeline",
        wait_for_completion=True
    )

    # -------------------
    # DAG dependencies
    # -------------------
    task_kaggle_auth >> task_snowflake_auth >> task_generate_profiles >> trigger_download_dag
