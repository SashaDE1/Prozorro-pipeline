from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
from scripts.api_functions import fetch_tenders_page

default_args = {
    'owner': 'rodtsevych',
    'depends_on_past': True,
    'start_date': datetime(2026, 5, 20),
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}

with DAG(
    dag_id='prozorro_pipeline',
    default_args=default_args,
    schedule_interval=timedelta(minutes=5),
    catchup=False,
    max_active_runs=1,
    tags=['prozorro']
) as dag:

    extract_task = PythonOperator(
        task_id='fetch_tenders_step',
        python_callable=fetch_tenders_page,
        provide_context=True
    )

    spark_transform_load_task = BashOperator(
        task_id='spark_transform_and_load',
        bash_command='python /opt/airflow/spark_jobs/process_tenders.py'
    )

    extract_task >> spark_transform_load_task