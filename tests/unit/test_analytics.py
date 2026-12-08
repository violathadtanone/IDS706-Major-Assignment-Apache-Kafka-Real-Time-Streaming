from datetime import datetime, timedelta, timezone

import pytest

from hospitalflow.analytics import _validate_patient_sequence
from hospitalflow.analytics import (
    AnalyticsConfig,
    calculate_alerts,
    calculate_utilization,
)
from hospitalflow.events import PatientTransition, ValidatedPatientEvent


def test_utilization_uses_configured_capacity() -> None:
    assert calculate_utilization(1, 2) == 50
    assert calculate_utilization(2, 2) == 100


def test_empty_waiting_room_has_no_oldest_wait_alert() -> None:
    alert, reasons = calculate_alerts(
        treatment_beds_occupied=0,
        treatment_bed_capacity=6,
        waiting_patient_count=0,
        congestion_threshold=6,
        oldest_wait_minutes=None,
        max_wait_minutes=60,
    )

    assert alert is False
    assert reasons == ()


def test_configurable_alert_thresholds_report_all_reasons() -> None:
    alert, reasons = calculate_alerts(
        treatment_beds_occupied=2,
        treatment_bed_capacity=2,
        waiting_patient_count=2,
        congestion_threshold=2,
        oldest_wait_minutes=60,
        max_wait_minutes=60,
    )

    assert alert is True
    assert reasons == (
        "treatment_beds_full",
        "waiting_room_congestion",
        "oldest_wait_exceeded",
    )


def test_analytics_config_defaults_congestion_to_bed_capacity(monkeypatch) -> None:
    monkeypatch.setenv("HOSPITALFLOW_BED_CAPACITY", "4")
    monkeypatch.delenv("HOSPITALFLOW_CONGESTION_THRESHOLD", raising=False)

    config = AnalyticsConfig.from_env()

    assert config.bed_capacity == 4
    assert config.congestion_threshold == 4


def test_invalid_analytics_capacity_is_rejected() -> None:
    with pytest.raises(ValueError, match="bed_capacity"):
        AnalyticsConfig(bed_capacity=0)


def test_utilization_reports_true_over_capacity_occupancy() -> None:
    assert calculate_utilization(3, 2) == 150


def test_missing_active_predecessor_state_is_recovered_from_transition(caplog) -> None:
    class _Result:
        def fetchone(self):
            return None

    class _Connection:
        def __init__(self) -> None:
            self.inserted: tuple[object, ...] | None = None

        def execute(self, query: str, params: tuple[object, ...]):
            if query.lstrip().startswith("INSERT INTO analytics_state"):
                self.inserted = params
            return _Result()

    simulated_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    event = ValidatedPatientEvent(
        transition=PatientTransition(
            event_id="recovery-event",
            patient_id="recovery-patient",
            simulated_at=simulated_at + timedelta(minutes=1),
            age_group="18-64",
            department="Emergency",
            triage_level=2,
            previous_status="ARRIVED",
            current_status="TRIAGED",
            arrival_time_simulated=simulated_at,
            wait_time_minutes=None,
        ),
        emitted_at_utc=simulated_at,
        payload={},
    )
    connection = _Connection()

    _validate_patient_sequence(connection, event, simulated_at)

    assert connection.inserted == (
        "recovery-patient",
        "ARRIVED",
        2,
        simulated_at,
        "recovery-event",
        simulated_at,
    )
    assert "Recovered missing prior analytics state" in caplog.text
