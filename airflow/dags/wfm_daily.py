"""Daily WFM lakehouse DAG: validate bronze partition, ingest to silver, run dbt build."""

from __future__ import annotations

import json
import logging
import os
import subprocess
import urllib.error
import urllib.request
from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow.sdk import dag, get_current_context, task

logger = logging.getLogger(__name__)


def _resolve_ds(context: dict[str, Any]) -> str:
    dag_run = context.get("dag_run")
    conf = (
        dag_run.get("conf") if isinstance(dag_run, dict) else getattr(dag_run, "conf", None)
    ) or {}
    conf_ds = conf.get("ds")
    if isinstance(conf_ds, str) and conf_ds:
        return conf_ds
    ds = context.get("ds")
    if isinstance(ds, str) and ds:
        return ds
    logical_date = context.get("logical_date")
    if logical_date is not None:
        return logical_date.astimezone(UTC).date().isoformat()
    raise ValueError("Unable to resolve run date (ds or logical_date) from Airflow context.")


def notify_failure(context: dict[str, Any]) -> None:
    """Emit a structured JSON alert log and optionally POST to ALERT_WEBHOOK_URL."""
    ti = context.get("task_instance") or context.get("ti")
    dag_obj = context.get("dag")
    logical_date = context.get("logical_date")
    try:
        resolved_ds: str | None = _resolve_ds(context)
    except ValueError:
        resolved_ds = None

    payload = {
        "dag_id": getattr(ti, "dag_id", None) or getattr(dag_obj, "dag_id", None),
        "task_id": getattr(ti, "task_id", None),
        "ds": resolved_ds,
        "logical_date": logical_date.isoformat() if logical_date is not None else None,
        "try_number": getattr(ti, "try_number", None),
        "exception": str(context.get("exception")),
    }
    encoded = json.dumps(payload, default=str)
    logger.error("[WFM_ALERT] %s", encoded)

    webhook_url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return

    req = urllib.request.Request(
        webhook_url,
        data=encoded.encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            logger.info("[WFM_ALERT] webhook delivered status=%s", getattr(resp, "status", None))
    except (urllib.error.URLError, OSError) as exc:
        logger.warning("[WFM_ALERT] webhook delivery failed: %s", exc)


default_args: dict[str, Any] = {
    "retries": 2,
    "retry_delay": timedelta(seconds=int(os.environ.get("WFM_RETRY_DELAY_SECONDS", "3"))),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(seconds=15),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="wfm_daily",
    schedule="@daily",
    start_date=datetime(2026, 11, 1, tzinfo=UTC),
    end_date=datetime(2026, 11, 30, tzinfo=UTC),
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
)
def wfm_daily() -> None:
    @task
    def check_bronze_partition() -> str:
        from pyarrow import fs as pafs

        from wfm.storage import get_fs, join_fs_path

        context = get_current_context()
        ds = _resolve_ds(context)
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
