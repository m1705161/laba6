from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


def hello():
    print("Hello from student DAG on OKDP")


with DAG(
    dag_id="ivanov_first_dag",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["student"],
) as dag:
    PythonOperator(task_id="hello", python_callable=hello)
