from datetime import datetime, timezone

from airflow.sdk import dag, task


@dag(start_date=datetime(2026, 1, 1, tzinfo=timezone.utc), schedule=None, catchup=False)
def environment_smoke():
    @task
    def check_local_execution() -> str:
        return "phase-0-ok"

    check_local_execution()


environment_smoke()
