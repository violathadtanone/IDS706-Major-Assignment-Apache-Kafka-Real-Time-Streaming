import json
from datetime import datetime, timezone

import pytest

from hospitalflow.events import REQUIRED_FIELDS, PatientTransition, event_json


def _transition(
    previous_status: str | None = None,
    current_status: str = "ARRIVED",
    wait_time_minutes: float | None = None,
) -> PatientTransition:
    simulated_at = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
    return PatientTransition(
        event_id="run-event-1",
        patient_id="run-patient-1",
        simulated_at=simulated_at,
        age_group="18-64",
        department="Emergency",
        triage_level=3,
        previous_status=previous_status,
        current_status=current_status,
        arrival_time_simulated=simulated_at,
        wait_time_minutes=wait_time_minutes,
    )


def test_event_json_matches_contract_and_keeps_clock_meanings_distinct() -> None:
    emitted_at = datetime(2026, 1, 1, 10, 5, tzinfo=timezone.utc)

    payload = json.loads(event_json(_transition(), emitted_at))

    assert set(payload) == REQUIRED_FIELDS
    assert payload["event_id"] == "run-event-1"
    assert payload["patient_id"] == "run-patient-1"
    assert payload["event_type"] == "STATUS_TRANSITION"
    assert payload["emitted_at_utc"] == "2026-01-01T10:05:00Z"
    assert payload["simulated_at"] == "2026-01-01T10:00:00Z"


@pytest.mark.parametrize(
    ("previous", "current"),
    [
        ("ARRIVED", "WAITING"),
        ("WAITING", "ADMITTED"),
        ("IN_TREATMENT", "TRIAGED"),
    ],
)
def test_event_rejects_invalid_lifecycle_transitions(
    previous: str, current: str
) -> None:
    with pytest.raises(ValueError, match="Invalid patient status transition"):
        event_json(_transition(previous, current), datetime.now(timezone.utc))


def test_event_rejects_negative_wait_time() -> None:
    transition = _transition("WAITING", "IN_TREATMENT", wait_time_minutes=-1)

    with pytest.raises(ValueError, match="finite and nonnegative"):
        event_json(transition, datetime.now(timezone.utc))
