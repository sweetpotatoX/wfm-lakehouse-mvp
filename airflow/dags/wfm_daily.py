"""Daily WFM lakehouse DAG: validate bronze partition, ingest to silver, run dbt build."""

from __future__ import annotations

import json
import logging
import os
import subprocess
from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow.sdk import dag, get_current_context, task

from wfm.alerts import notify_failure, resolve_ds

logger = logging.getLogger(__name__)


default_args: dict[str, Any] = {
    "retries": 2,
    "retry_delay": timedelta(seconds=int(os.environ.get("WFM_RETRY_DELAY_SECONDS", "3"))),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(seconds=15),
    "on_failure_callback": notify_failure,
}


_start_date = date.fromisoformat(os.environ.get("WFM_START_DATE", "2026-11-01"))


@dag(
    dag_id="wfm_daily",
    schedule="@daily",
    start_date=datetime(_start_date.year, _start_date.month, _start_date.day, tzinfo=UTC),
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args=default_args,
)
def wfm_daily() -> None:
    @task
    def check_bronze_partition() -> str:
        from pyarrow import fs as pafs

        from wfm.storage import get_fs, join_fs_path

        context = get_current_context()
        ds = resolve_ds(context)
        storage_root = os.environ["WFM_STORAGE_ROOT"]
        fs, base_path = get_fs(storage_root)

        required_paths = [
            join_fs_path(fs, base_path, "bronze", "agent_states", f"dt={ds}", "events.jsonl"),
            join_fs_path(fs, base_path, "bronze", "schedules", f"dt={ds}", "schedules.parquet"),
        ]
        missing = [p for p in required_paths if fs.get_file_info(p).type != pafs.FileType.File]
        if missing:
            raise FileNotFoundError(f"Missing bronze partition files for {ds}: {missing}")

        logger.info("Bronze partition verified for %s: %s", ds, required_paths)
        return ds

    @task
    def bronze_to_silver(run_ds: str) -> dict[str, Any]:
        from wfm.ingest.bronze_to_silver import run

        storage_root = os.environ["WFM_STORAGE_ROOT"]
        counts = run(date.fromisoformat(run_ds), storage_root)
        logger.info("Bronze-to-silver counts for %s: %s", run_ds, json.dumps(counts))
        return counts

    @task
    def dbt_build() -> None:
        cmd = [
            "dbt",
            "build",
            "--project-dir",
            "/opt/airflow/dbt_wfm",
            "--profiles-dir",
            "/opt/airflow/dbt_wfm",
            "--target",
            "dev",
        ]
        result = subprocess.run(cmd, check=False, capture_output=True, text=True)
        if result.stdout:
            logger.info("dbt stdout:\n%s", result.stdout)
        if result.stderr:
            logger.warning("dbt stderr:\n%s", result.stderr)
        result.check_returncode()

    ds = check_bronze_partition()
    ingested = bronze_to_silver(ds)
    ingested >> dbt_build()


wfm_daily()
