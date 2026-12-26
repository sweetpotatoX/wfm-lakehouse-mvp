"""Airflow-independent alert formatting and run-date resolution helpers."""

from __future__ import annotations

import json
import logging
import os
import urllib.error
import urllib.request
from datetime import UTC
from typing import Any

logger = logging.getLogger(__name__)


def resolve_ds(context: dict[str, Any]) -> str:
    """Resolve the run date string from a DAG context mapping."""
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
    exc = context.get("exception")
    try:
        resolved_ds: str | None = resolve_ds(context)
    except ValueError:
        resolved_ds = None

    payload = {
        "dag_id": getattr(ti, "dag_id", None) or getattr(dag_obj, "dag_id", None),
        "task_id": getattr(ti, "task_id", None),
        "ds": resolved_ds,
        "logical_date": logical_date.isoformat() if logical_date is not None else None,
        "try_number": getattr(ti, "try_number", None),
        "exception": f"{type(exc).__name__}: {exc}" if exc is not None else None,
        "reason": context.get("reason"),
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
