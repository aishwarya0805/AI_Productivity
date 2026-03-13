Project Title- AI Productivity Data Pipeline (Airflow + Snowflake + dbt)

Overview
This project implements an end-to-end modern data engineering pipeline that automates data 
ingestion, transformation, and testing using Apache Airflow, Snowflake, and dbt.
The pipeline downloads an AI workplace productivity dataset from Kaggle, loads it into 
Snowflake, performs transformations using dbt, and validates data quality with dbt tests.
The entire workflow is orchestrated using Apache Airflow DAGs.

Architecture
Kaggle Dataset
↓
Airflow Authentication DAG
↓
Dataset Download
↓
Snowflake Raw Tables
↓
dbt Transformations
↓
dbt Data Tests

Tech Stack
Apache Airflow – Workflow orchestration
Snowflake – Cloud data warehouse
dbt(Data Build Tool) – Data transformation & testing
Python – Data ingestion and automation
Kaggle API – Dataset download
Pandas – CSV processing
GitHub – Version control

Project Workflow
The pipeline consists of three Airflow DAGs.

1. Authentication DAG
DAG: dag_auth_connections
This DAG performs the following:
Authenticates Kaggle using Airflow connection
Tests Snowflake connection
Dynamically generates dbt profiles.yml
Triggers the main pipeline DAG

Tasks:
kaggle_auth
    ↓
snowflake_auth
    ↓
generate_dbt_profiles
    ↓
trigger_data_download

2. Data Download DAG
DAG: dag_kaggle_download
Responsibilities:
Downloads the dataset from Kaggle
Triggers the Snowflake loading DAG

Tasks:
download_dataset
        ↓
trigger_snowflake_load

3. End-to-End Data Pipeline
DAG: end_to_end_ai_productivity_pipeline
This DAG performs the complete ETL workflow:
Download dataset from Kaggle
Load CSV files into Snowflake RAW tables
Run dbt transformations
Execute dbt tests

Tasks:
download_dataset
        ↓
load_all_csvs_to_snowflake
        ↓
dbt_run_models
        ↓
dbt_test_models

Data Pipeline Steps
Step 1: Data Ingestion
The pipeline downloads the dataset from Kaggle using:
kaggle datasets download

Dataset used:
AI Tool Usage and Workplace Productivity Dataset

Step 2: Snowflake Data Load
All CSV files are automatically detected and loaded into Snowflake.

Features:
Dynamic table creation
Automatic column normalization
Bulk loading using write_pandas

Tables are created in:
DATABASE: DE_POC
SCHEMA: RAW

Example table name:
RAW_EMPLOYEE_PRODUCTIVITY

Step 3: dbt Transformations
dbt is used to build transformation models on top of RAW tables.

Command executed:
dbt run

This builds the analytics layer.

Step 4: Data Quality Testing
dbt tests ensure:
Data integrity
Schema validation
Column constraints

Command executed:
dbt test

Project Structure
airflow-data-pipeline/
│
├── dags/
│   ├── auth_dag.py
│    end_to_end_productivity_pipeline.py
│
├── data/
│   └── kaggle dataset csv files
│
├── dbt/
│   └── my_dbt_project/
│
├── requirements.txt
│
└── README

Airflow Connections Required
Create the following Airflow connections-

Kaggle Connection
Conn Id: kaggle_conn
Login: Kaggle Username
Password: Kaggle API Key
Snowflake Connection
Conn Id: snowflake_conn3

Extra:
{
 "account": "your_account",
 "warehouse": "your_warehouse",
 "database": "DE_POC",
 "schema": "RAW",
 "role": "your_role"
}

Installation
1. Clone the repository
git clone https://github.com/yourusername/airflow-ai-productivity-pipeline.git
cd airflow-ai-productivity-pipeline

2. Install dependencies
pip install -r requirements.txt

Example requirements:
apache-airflow
snowflake-connector-python
pandas
dbt-core
dbt-snowflake
kaggle
pyyaml

3.  Configure Kaggle API
Place your Kaggle API credentials in:
~/.kaggle/kaggle.json
Or configure through Airflow connection.

4. Start Airflow
airflow standalone

5. Enable DAG
Enable:
dag_auth_connections
This will automatically trigger the rest of the pipeline.

Example Pipeline Execution
Airflow UI will show the DAG dependency flow:
Auth DAG
   ↓
Download DAG
   ↓
Snowflake Load
   ↓
dbt Run
   ↓
dbt Test

Key Features
✔ Fully automated data pipeline
✔ Dynamic Snowflake table creation
✔ dbt transformation layer
✔ Data quality testing
✔ Modular Airflow DAG design
✔ End-to-end orchestration

Future Improvements
Add S3 staging layer
Implement incremental dbt models
Add data quality checks with Great Expectations
Containerize using Docker
Deploy on Airflow Cloud / MWAA

Author-
Aishwarya M
Data Engineer
Specializing in Snowflake, dbt, and Data Pipelines
