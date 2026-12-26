"""Tests for alert payload formatting and run-date resolution."""

from __future__ import annotations

import json
import logging
import urllib.request
from datetime import UTC, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from wfm.alerts import notify_failure, resolve_ds


def _parse_alert_payload(caplog: pytest.LogCaptureFixture) -> tuple[str, dict[str, object]]:
    messages = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("[WFM_ALERT] ")
    ]
    assert len(messages) == 1
    raw_json = messages[0].removeprefix("[WFM_ALERT] ")
    return raw_json, json.loads(raw_json)


def test_notify_failure_formats_exception_and_reason(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    mock_urlopen = MagicMock()
    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)

    logical_date = datetime(2026, 11, 2, 0, 0, tzinfo=UTC)
    context = {
        "task_instance": SimpleNamespace(dag_id="wfm_daily", task_id="ingest", try_number=2),
        "ds": "2026-11-02",
        "logical_date": logical_date,
        "exception": ValueError("boom"),
        "reason": "upstream_error",
    }

    with caplog.at_level(logging.ERROR, logger="wfm.alerts"):
        notify_failure(context)

    _, payload = _parse_alert_payload(caplog)
    assert payload == {
        "dag_id": "wfm_daily",
        "task_id": "ingest",
        "ds": "2026-11-02",
        "logical_date": logical_date.isoformat(),
        "try_number": 2,
        "exception": "ValueError: boom",
        "reason": "upstream_error",
    }
    mock_urlopen.assert_not_called()


def test_notify_failure_missing_exception_logs_json_null(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    mock_urlopen = MagicMock()
    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)

    context = {
        "dag": SimpleNamespace(dag_id="wfm_daily"),
        "ds": "2026-11-03",
    }

    with caplog.at_level(logging.ERROR, logger="wfm.alerts"):
        notify_failure(context)

    raw_json, payload = _parse_alert_payload(caplog)
    assert '"exception": null' in raw_json
    assert '"None"' not in raw_json
    assert payload["exception"] is None
    assert "reason" in payload
    assert payload["reason"] is None
    mock_urlopen.assert_not_called()


@pytest.mark.parametrize("webhook_value", [None, "", "   "])
def test_notify_failure_skips_webhook_when_unset_or_empty(
    webhook_value: str | None,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if webhook_value is None:
        monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    else:
        monkeypatch.setenv("ALERT_WEBHOOK_URL", webhook_value)
    mock_urlopen = MagicMock()
    monkeypatch.setattr(urllib.request, "urlopen", mock_urlopen)

    with caplog.at_level(logging.ERROR, logger="wfm.alerts"):
        notify_failure({"ds": "2026-11-04"})

    mock_urlopen.assert_not_called()


def test_resolve_ds_prefers_conf_ds_dict_and_object() -> None:
    dict_ctx = {
        "dag_run": {"conf": {"ds": "2026-11-05"}},
        "ds": "2026-11-01",
        "logical_date": datetime(2026, 11, 2, tzinfo=UTC),
    }
    assert resolve_ds(dict_ctx) == "2026-11-05"

    obj_ctx = {
        "dag_run": SimpleNamespace(conf={"ds": "2026-11-06"}),
        "ds": "2026-11-01",
    }
    assert resolve_ds(obj_ctx) == "2026-11-06"


def test_resolve_ds_falls_back_to_ds_then_logical_date_utc() -> None:
    ds_ctx = {
        "ds": "2026-11-07",
        "logical_date": datetime(2026, 11, 8, 12, 0, tzinfo=UTC),
    }
    assert resolve_ds(ds_ctx) == "2026-11-07"

    logical_ctx = {
        "dag_run": {"conf": {}},
        "ds": "",
        "logical_date": datetime(2026, 11, 8, 1, 30, tzinfo=timezone(timedelta(hours=3))),
    }
    assert resolve_ds(logical_ctx) == "2026-11-07"


def test_resolve_ds_raises_when_missing() -> None:
    with pytest.raises(ValueError, match="Unable to resolve run date"):
        resolve_ds({})

    with pytest.raises(ValueError, match="Unable to resolve run date"):
        resolve_ds({"dag_run": {"conf": {}}, "ds": "", "logical_date": None})
