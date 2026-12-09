"""Weekly cloud pipeline from source files to validated BigQuery marts."""
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from pipeline import bq, gcs
from pipeline.config import SOURCES


@dag(
    dag_id="flights_pipeline_gcp",
    schedule="@weekly",
    start_date=pendulum.datetime(2026, 9, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={
        "owner": "deng-team",
        "retries": 3,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=10),
    },
    tags=["deng", "flights", "gcp"],
    doc_md=__doc__,
)
def flights_pipeline_gcp():
    @task
    def extract_source(source: str) -> dict:
        return gcs.extract_to_gcs(source, get_current_context()["ds"])

    @task
    def validate_source(file_info: dict) -> dict:
        gcs.validate_gcs(file_info["source"], file_info["uri"])
        return file_info

    @task
    def load_source(file_info: dict) -> dict:
        return bq.load_raw(
            source=file_info["source"],
            load_uri=file_info["load_uri"],
            columns=file_info["columns"],
            sha256=file_info["sha256"],
            run_id=get_current_context()["run_id"],
        )

    @task
    def build_staging():
        return bq.run_layer("staging")

    @task
    def build_mart():
        return bq.run_layer("mart")

    @task(retries=0)
    def quality_checks():
        return bq.run_checks()

    staging = build_staging()
    for source in SOURCES:
        extracted = extract_source.override(task_id=f"extract_{source}")(source)
        validated = validate_source.override(task_id=f"validate_{source}")(extracted)
        loaded = load_source.override(task_id=f"load_raw_{source}")(validated)
        loaded >> staging

    staging >> build_mart() >> quality_checks()


flights_pipeline_gcp()
