from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator 


def dire_bonjour():
    print("Bonjour depuis Airflow !")


with DAG(
    dag_id="hello_orion",
    start_date=datetime(2026,12,1),
    schedule="@daily",
    catchup=False,
    tags=['Formation'],
) as dag:
    debut =BashOperator(
        task_id="debut",
        bash_command="echo 'Le pipeline démarre'",
    )
    bonjour= PythonOperator(
        task_id="Bonjour",
        python_callable=dire_bonjour,
    )
    fin = BashOperator(
        task_id="fin",
        bash_command="date",
    )

    debut >> bonjour >> fin