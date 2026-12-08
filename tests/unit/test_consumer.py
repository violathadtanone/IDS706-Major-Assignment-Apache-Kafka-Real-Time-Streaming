import json
from datetime import datetime, timezone

import pytest

from hospitalflow import consumer as consumer_module
from hospitalflow.events import PatientTransition, event_json
from hospitalflow.storage import StorageSettings


def _event_json(event_id: str = "event-1") -> str:
    timestamp = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
    transition = PatientTransition(
        event_id=event_id,
        patient_id=f"patient-{event_id}",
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


def test_storage_group_defaults_to_hospital_storage(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "test-password")
    monkeypatch.delenv("KAFKA_GROUP_ID", raising=False)

    settings = StorageSettings.from_env()

    assert settings.group_id == "hospital-storage"


def test_message_offset_commits_after_database_transaction(monkeypatch) -> None:
    calls: list[str] = []

    def persist(_connection: object, _event: object) -> bool:
        calls.append("database")
        return True

    monkeypatch.setattr(consumer_module, "persist_raw_event", persist)
    inserted = consumer_module.process_message(
        _FakeMessage(_event_json()),
        _FakeConsumer(calls),
        connection=object(),
    )

    assert inserted is True
    assert calls == ["database", "offset"]


def test_database_failure_does_not_commit_offset(monkeypatch) -> None:
    calls: list[str] = []

    def fail(_connection: object, _event: object) -> bool:
        calls.append("database")
        raise RuntimeError("database unavailable")

    monkeypatch.setattr(consumer_module, "persist_raw_event", fail)

    with pytest.raises(RuntimeError, match="database unavailable"):
        consumer_module.process_message(
            _FakeMessage(_event_json()),
            _FakeConsumer(calls),
            connection=object(),
        )

    assert calls == ["database"]


def test_offset_commit_error_stops_processing(monkeypatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(
        consumer_module,
        "persist_raw_event",
        lambda _connection, _event: calls.append("database") or True,
    )

    with pytest.raises(RuntimeError, match="Kafka offset commit failed"):
        consumer_module.process_message(
            _FakeMessage(_event_json()),
            _FakeConsumer(calls, commit_error="broker unavailable"),
            connection=object(),
        )

    assert calls == ["database", "offset"]


def test_consumer_rejects_invalid_event_without_committing(monkeypatch) -> None:
    calls: list[str] = []
    payload = json.loads(_event_json())
    payload["current_status"] = "DISCHARGED"

    with pytest.raises(ValueError, match="Invalid patient status transition"):
        consumer_module.process_message(
            _FakeMessage(json.dumps(payload)),
            _FakeConsumer(calls),
            connection=object(),
        )

    assert calls == []
