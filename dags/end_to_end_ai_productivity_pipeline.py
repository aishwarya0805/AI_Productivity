from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

import os
import pendulum

default_args = {
"owner": "sameer",
"start_date": pendulum.datetime(2026, 2, 13, tz="UTC"),
"retries": 1,
}

DATA_DIR = "/Users/sameer/airflow/data"
SNOWFLAKE_CONN_ID = "snowflake_conn"
DATABASE = "DE_POC"
SCHEMA = "RAW"

DBT_PROJECT_DIR = "/Users/sameer/Aish_Interview_prep/Aish_prac/DBT/my_dbt_project"
DBT_PROFILES_DIR = "/Users/sameer/.dbt"

def load_all_csvs():
# Heavy imports inside function (better for scheduler)
    import pandas as pd
    from snowflake.connector.pandas_tools import write_pandas

    hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
    conn = hook.get_conn()
    cur = conn.cursor()

    cur.execute(f"USE DATABASE {DATABASE}")
    cur.execute(f"USE SCHEMA {SCHEMA}")

    for file_name in os.listdir(DATA_DIR):

        if file_name.endswith(".csv"):

            table_name = f"RAW_{os.path.splitext(file_name)[0].upper()}"
            file_path = os.path.join(DATA_DIR, file_name)

            print(f"Processing file: {file_name}")

            df = pd.read_csv(file_path)

            # Normalize column names
            df.columns = (
                df.columns
                .str.strip()
                .str.upper()
                .str.replace(" ", "_")
            )

            columns = ", ".join([f"{col} STRING" for col in df.columns])

            cur.execute(
                f"CREATE TABLE IF NOT EXISTS {table_name} ({columns})"
            )

            print(f"Loading data into {table_name}")

            success, nchunks, nrows, _ = write_pandas(conn, df, table_name)

            if success:
                print(f"{table_name} loaded successfully ({nrows} rows)")
            else:
                print(f"Failed to load {table_name}")

    cur.close()
    conn.close()


with DAG(
    dag_id="end_to_end_ai_productivity_pipeline",
    default_args=default_args,
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["pipeline", "snowflake", "dbt"],
    ) as dag:

    # Step 1: Download dataset from Kaggle
    download_dataset = BashOperator(
        task_id="download_dataset",
        bash_command="""
        kaggle datasets download vishardmehta/ai-tool-usage-and-workplace-productivity-dataset \
        -p /Users/sameer/airflow/data \
        --unzip
        """,
    )

    # Step 2: Load CSV files to Snowflake
    load_to_snowflake = PythonOperator(
        task_id="load_all_csvs_to_snowflake",
        python_callable=load_all_csvs,
    )

    # Step 3: Run dbt models
    dbt_run = BashOperator(
        task_id="dbt_run_models",
        bash_command=f"""
        cd {DBT_PROJECT_DIR} &&
        dbt run --profiles-dir {DBT_PROFILES_DIR}
        """,
    )

    # Step 4: Run dbt tests
    dbt_test = BashOperator(
        task_id="dbt_test_models",
        bash_command=f"""
        cd {DBT_PROJECT_DIR} &&
        dbt test --profiles-dir {DBT_PROFILES_DIR}
        """,
    )

    download_dataset >> load_to_snowflake >> dbt_run >> dbt_test

