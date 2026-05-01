from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator


def _greet(name: str):
    print(f"Hello, {name}! Task executed by Celery worker.")


with DAG(
    dag_id="example_celery_dag",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["example"],
) as dag:

    start = BashOperator(
        task_id="start",
        bash_command='echo "DAG started at $(date)"',
    )

    greet = PythonOperator(
        task_id="greet",
        python_callable=_greet,
        op_kwargs={"name": "Airflow"},
    )

    end = BashOperator(
        task_id="end",
        bash_command='echo "DAG finished at $(date)"',
    )

    start >> greet >> end
