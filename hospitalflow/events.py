from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


EVENT_TYPE = "STATUS_TRANSITION"
ALLOWED_TRANSITIONS: dict[str | None, frozenset[str]] = {
    None: frozenset({"ARRIVED"}),
    "ARRIVED": frozenset({"TRIAGED"}),
    "TRIAGED": frozenset({"WAITING"}),
    "WAITING": frozenset({"IN_TREATMENT"}),
    "IN_TREATMENT": frozenset({"ADMITTED", "DISCHARGED"}),
}
REQUIRED_FIELDS = frozenset(
    {
        "event_id",
        "patient_id",
        "emitted_at_utc",
        "simulated_at",
        "event_type",
        "age_group",
        "department",
        "triage_level",
        "previous_status",
        "current_status",
        "arrival_time_simulated",
        "wait_time_minutes",
    }
)


@dataclass(frozen=True, slots=True)
class PatientTransition:
    event_id: str
    patient_id: str
    simulated_at: datetime
    age_group: str
    department: str
    triage_level: int
    previous_status: str | None
    current_status: str
    arrival_time_simulated: datetime
    wait_time_minutes: float | None


@dataclass(frozen=True, slots=True)
class ValidatedPatientEvent:
    transition: PatientTransition
    emitted_at_utc: datetime
    payload: dict[str, Any]


def _format_timestamp(value: datetime, field_name: str) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field_name} must be timezone-aware")
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_timestamp(value: Any, field_name: str) -> datetime:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a timestamp string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a valid ISO-8601 timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field_name} must include a timezone")
    return parsed


def _required_string(payload: dict[str, Any], field_name: str) -> str:
    value = payload[field_name]
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def parse_event_payload(value: bytes | str) -> ValidatedPatientEvent:
    try:
        payload = json.loads(value)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as exc:
        raise ValueError("Event must contain valid JSON") from exc
    if not isinstance(payload, dict):
        raise ValueError("Event JSON must be an object")
    if set(payload) != REQUIRED_FIELDS:
        raise ValueError("Event fields do not match the required schema")
    if payload["event_type"] != EVENT_TYPE:
        raise ValueError(f"event_type must be {EVENT_TYPE}")

    event_id = _required_string(payload, "event_id")
    patient_id = _required_string(payload, "patient_id")
    age_group = _required_string(payload, "age_group")
    department = _required_string(payload, "department")
    triage_level = payload["triage_level"]
    if isinstance(triage_level, bool) or not isinstance(triage_level, int):
        raise ValueError("triage_level must be an integer")
    previous_status = payload["previous_status"]
    if previous_status is not None and not isinstance(previous_status, str):
        raise ValueError("previous_status must be a string or null")
    current_status = _required_string(payload, "current_status")
    wait_time_minutes = payload["wait_time_minutes"]
    if wait_time_minutes is not None:
        if isinstance(wait_time_minutes, bool) or not isinstance(
            wait_time_minutes, (int, float)
        ):
            raise ValueError("wait_time_minutes must be a number or null")
        wait_time_minutes = float(wait_time_minutes)

    emitted_at_utc = _parse_timestamp(payload["emitted_at_utc"], "emitted_at_utc")
    transition = PatientTransition(
        event_id=event_id,
        patient_id=patient_id,
        simulated_at=_parse_timestamp(payload["simulated_at"], "simulated_at"),
        age_group=age_group,
        department=department,
        triage_level=triage_level,
        previous_status=previous_status,
        current_status=current_status,
        arrival_time_simulated=_parse_timestamp(
            payload["arrival_time_simulated"], "arrival_time_simulated"
        ),
        wait_time_minutes=wait_time_minutes,
    )
    event_payload(transition, emitted_at_utc)
    return ValidatedPatientEvent(
        transition=transition,
        emitted_at_utc=emitted_at_utc,
        payload=payload,
    )


def event_payload(
    transition: PatientTransition, emitted_at_utc: datetime
) -> dict[str, Any]:
    if not transition.event_id or not transition.patient_id:
        raise ValueError("event_id and patient_id must be non-empty")
    if transition.current_status not in ALLOWED_TRANSITIONS.get(
        transition.previous_status, frozenset()
    ):
        raise ValueError(
            f"Invalid patient status transition: {transition.previous_status} "
            f"-> {transition.current_status}"
        )
    if not 1 <= transition.triage_level <= 5:
        raise ValueError("triage_level must be between 1 and 5")
    if transition.simulated_at < transition.arrival_time_simulated:
        raise ValueError("simulated_at cannot precede arrival_time_simulated")
    if transition.wait_time_minutes is not None and (
        not math.isfinite(transition.wait_time_minutes)
        or transition.wait_time_minutes < 0
    ):
        raise ValueError("wait_time_minutes must be finite and nonnegative")
    if (
        transition.current_status == "IN_TREATMENT"
        and transition.wait_time_minutes is None
    ):
        raise ValueError("IN_TREATMENT events require wait_time_minutes")

    return {
        "event_id": transition.event_id,
        "patient_id": transition.patient_id,
        "emitted_at_utc": _format_timestamp(emitted_at_utc, "emitted_at_utc"),
        "simulated_at": _format_timestamp(transition.simulated_at, "simulated_at"),
        "event_type": EVENT_TYPE,
        "age_group": transition.age_group,
        "department": transition.department,
        "triage_level": transition.triage_level,
        "previous_status": transition.previous_status,
        "current_status": transition.current_status,
        "arrival_time_simulated": _format_timestamp(
            transition.arrival_time_simulated, "arrival_time_simulated"
        ),
        "wait_time_minutes": transition.wait_time_minutes,
    }


def event_json(transition: PatientTransition, emitted_at_utc: datetime) -> str:
    return json.dumps(
        event_payload(transition, emitted_at_utc),
        separators=(",", ":"),
        allow_nan=False,
    )
