from __future__ import annotations

from datetime import datetime, timezone

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from src.etl import run_etl_from_env


@dag(
    dag_id="pid_telemetry_etl",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["pid", "telemetry", "data-quality"],
)
def telemetry_etl():
    @task
    def load_recent_telemetry() -> dict:
        context = get_current_context()
        dag_run = context.get("dag_run")
        configuration = dag_run.conf if dag_run and dag_run.conf else {}
        days = int(configuration.get("days", 7))
        job_id = f"{context['dag'].dag_id}:{context['run_id']}"
        result = run_etl_from_env(days=days, job_id=job_id)
        return result.quality_report

    load_recent_telemetry()


dag = telemetry_etl()
