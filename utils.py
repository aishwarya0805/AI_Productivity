import os
from kaggle.api.kaggle_api_extended import KaggleApi
import snowflake.connector
import subprocess

def kaggle_auth():
    os.environ['KAGGLE_USERNAME'] = 'aishwarya05'
    os.environ['KAGGLE_KEY'] = 'KGAT_7fce05bd22e57bbeeff6dd5262335352'
    api = KaggleApi()
    api.authenticate()
    print("Kaggle authenticated ✅")

def snowflake_auth():
    conn = snowflake.connector.connect(
        user='samaish',
        password='AishwaryaM2026',
        account='NQB12709.us-west-2.aws',
        warehouse='COMPUTE_WH',
        database='DE_POC',
        schema='DE_DBT'
    )
    print("Snowflake connected ✅")
    conn.close()

def run_dbt():
    subprocess.run(['dbt', 'run'], cwd='/Users/sameer/airflow/dags/my_dbt_project', check=True)
    print("DBT run completed ✅")

def download_kaggle_dataset():
    from kaggle.api.kaggle_api_extended import KaggleApi
    api = KaggleApi()
    api.authenticate()
    api.dataset_download_files('username/dataset-name', path='~/airflow/data', unzip=True)
    print("Kaggle dataset downloaded ✅")

def load_to_snowflake():
    import snowflake.connector
    conn = snowflake.connector.connect(
        user='samaish',
        password='AishwaryaM2026',
        account='NQB12709.us-west-2.aws',
        warehouse='compute_wh',
        database='DE_POC',
        schema='DE_DBT'
    )
    cs = conn.cursor()
    cs.execute("""
        COPY INTO my_table
        FROM @~/airflow/data/dataset.csv
        FILE_FORMAT=(TYPE=CSV FIELD_OPTIONALLY_ENCLOSED_BY='"' SKIP_HEADER=1)
    """)
    conn.commit()
    cs.close()
    conn.close()
    print("Data loaded into Snowflake ✅")
