from datetime import datetime
from airflow.sdk import dag, task


@dag(
    dag_id='taskflow_bye',
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
)
def hello_taskflow():
    @task
    def extraire() -> list[int]:
        return [14, 5, 30]

    @task
    def transformer(valeurs: list[int]) -> int:
        return sum(valeurs)

    @task
    def total(valeur: int):
        print(f"La somme fait:{valeur}")

    total(transformer(extraire()))


hello_taskflow()
