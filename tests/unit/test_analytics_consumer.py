import json
from datetime import datetime, timezone

import pytest

from hospitalflow import analytics_consumer as analytics_consumer_module
from hospitalflow.analytics import AnalyticsConfig
from hospitalflow.events import PatientTransition, event_json
from hospitalflow.forecasting import ForecastSettings
from hospitalflow.storage import StorageSettings


def _event_json() -> str:
    timestamp = datetime(2026, 1, 1, tzinfo=timezone.utc)
    transition = PatientTransition(
        event_id="analytics-event-1",
        patient_id="analytics-patient-1",
        simulated_at=timestamp,
        age_group="18-64",
        department="Emergency",
        triage_level=3,
        previous_status=None,
        current_status="ARRIVED",
        arrival_time_simulated=timestamp,
        wait_time_minutes=None,
    )
    return event_json(transition, timestamp)


class _FakeMessage:
    def __init__(self, value: str, error: object = None) -> None:
        self._value = value
        self._error = error

    def error(self) -> object:
        return self._error

    def value(self) -> bytes:
        return self._value.encode()

    def topic(self) -> str:
        return "hospital-patient-events"

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return 0


class _FakeConsumer:
    def __init__(self, calls: list[str], commit_error: object = None) -> None:
        self.calls = calls
        self.commit_error = commit_error

    def commit(self, *, message: object, asynchronous: bool) -> list[object]:
        del message
        assert asynchronous is False
        self.calls.append("offset")
        if self.commit_error is not None:
            return [type("Partition", (), {"error": self.commit_error})()]
        return []


def test_analytics_group_defaults_to_hospital_analytics(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "test-password")
    monkeypatch.delenv("KAFKA_GROUP_ID", raising=False)

    settings = StorageSettings.from_env(group_id_default="hospital-analytics")

    assert settings.group_id == "hospital-analytics"


def test_analytics_offset_commits_after_database_transaction(monkeypatch) -> None:
    calls: list[str] = []

    def persist(_connection, _event, _config, calculated_at_utc=None):
        assert calculated_at_utc is None
        calls.append("database")
        return 12

    monkeypatch.setattr(
        analytics_consumer_module,
        "persist_analytics_event",
        persist,
    )
    snapshot_id = analytics_consumer_module.process_message(
        _FakeMessage(_event_json()),
        _FakeConsumer(calls),
        connection=object(),
        config=AnalyticsConfig(),
    )

    assert snapshot_id == 12
    assert calls == ["database", "offset"]


def test_duplicate_analytics_event_commits_without_new_snapshot(monkeypatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(
        analytics_consumer_module,
        "persist_analytics_event",
        lambda *_args, **_kwargs: calls.append("database") or None,
    )

    snapshot_id = analytics_consumer_module.process_message(
        _FakeMessage(_event_json()),
        _FakeConsumer(calls),
        connection=object(),
        config=AnalyticsConfig(),
    )

    assert snapshot_id is None
    assert calls == ["database", "offset"]


def test_analytics_database_failure_does_not_commit_offset(monkeypatch) -> None:
    calls: list[str] = []

    def fail(*_args, **_kwargs):
        calls.append("database")
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(
        analytics_consumer_module,
        "persist_analytics_event",
        fail,
    )
    with pytest.raises(RuntimeError, match="database unavailable"):
        analytics_consumer_module.process_message(
            _FakeMessage(_event_json()),
            _FakeConsumer(calls),
            connection=object(),
            config=AnalyticsConfig(),
        )

    assert calls == ["database"]


def test_forecasting_failure_is_logged_and_isolated(monkeypatch, caplog) -> None:
    def fail(_storage_settings, _forecast_settings):
        raise RuntimeError("forecast store unavailable")

    monkeypatch.setattr(analytics_consumer_module, "_process_forecasts", fail)

    result = analytics_consumer_module._attempt_forecasts(
        StorageSettings(
            bootstrap_servers="localhost:9092",
            topic="hospital-patient-events",
            group_id="hospital-analytics",
            postgres_host="localhost",
            postgres_port=5432,
            postgres_db="hospitalflow",
            postgres_user="hospitalflow",
            postgres_password="test-password",
        ),
        ForecastSettings(),
    )

    assert result is None
    assert "Optional forecasting failed" in caplog.text
    assert "forecast store unavailable" in caplog.text


def test_invalid_analytics_payload_is_not_committed() -> None:
    calls: list[str] = []
    payload = json.loads(_event_json())
    payload["current_status"] = "DISCHARGED"

    with pytest.raises(ValueError, match="Invalid patient status transition"):
        analytics_consumer_module.process_message(
            _FakeMessage(json.dumps(payload)),
            _FakeConsumer(calls),
            connection=object(),
            config=AnalyticsConfig(),
        )

    assert calls == []
