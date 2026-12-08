from __future__ import annotations

import json
import logging
import math
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import psycopg

from hospitalflow.events import ALLOWED_TRANSITIONS, EVENT_TYPE, ValidatedPatientEvent


ACTIVE_STATUSES = ("ARRIVED", "TRIAGED", "WAITING", "IN_TREATMENT")
LOGGER = logging.getLogger("hospitalflow.analytics")


@dataclass(frozen=True, slots=True)
class AnalyticsConfig:
    bed_capacity: int = 6
    rolling_window_minutes: int = 60
    congestion_threshold: int = 6
    max_wait_minutes: float = 60.0

    @classmethod
    def from_env(cls) -> AnalyticsConfig:
        bed_capacity = int(os.getenv("HOSPITALFLOW_BED_CAPACITY", "6"))
        raw_congestion_threshold = os.getenv("HOSPITALFLOW_CONGESTION_THRESHOLD")
        return cls(
            bed_capacity=bed_capacity,
            rolling_window_minutes=int(
                os.getenv("HOSPITALFLOW_ROLLING_WINDOW_MINUTES", "60")
            ),
            congestion_threshold=(
                int(raw_congestion_threshold)
                if raw_congestion_threshold
                else bed_capacity
            ),
            max_wait_minutes=float(
                os.getenv("HOSPITALFLOW_MAX_WAIT_MINUTES", "60")
            ),
        )

    def __post_init__(self) -> None:
        if self.bed_capacity < 1:
            raise ValueError("bed_capacity must be at least one")
        if self.rolling_window_minutes < 1:
            raise ValueError("rolling_window_minutes must be at least one")
        if self.congestion_threshold < 1:
            raise ValueError("congestion_threshold must be at least one")
        if not math.isfinite(self.max_wait_minutes) or self.max_wait_minutes <= 0:
            raise ValueError("max_wait_minutes must be finite and positive")


@dataclass(frozen=True, slots=True)
class SnapshotValues:
    active_patient_count: int
    rolling_average_wait_minutes: float | None
    treatment_beds_occupied: int
    treatment_bed_capacity: int
    treatment_bed_utilization_percent: float
    throughput_count: int
    admission_count: int
    discharge_count: int
    waiting_patient_count: int
    waiting_room_congested: bool
    oldest_wait_minutes: float | None
    capacity_alert: bool
    alert_reasons: tuple[str, ...]


def calculate_alerts(
    treatment_beds_occupied: int,
    treatment_bed_capacity: int,
    waiting_patient_count: int,
    congestion_threshold: int,
    oldest_wait_minutes: float | None,
    max_wait_minutes: float,
) -> tuple[bool, tuple[str, ...]]:
    reasons: list[str] = []
    if treatment_beds_occupied >= treatment_bed_capacity:
        reasons.append("treatment_beds_full")
    if waiting_patient_count >= congestion_threshold:
        reasons.append("waiting_room_congestion")
    if oldest_wait_minutes is not None and oldest_wait_minutes >= max_wait_minutes:
        reasons.append("oldest_wait_exceeded")
    return bool(reasons), tuple(reasons)


def calculate_utilization(occupied: int, capacity: int) -> float:
    if capacity < 1:
        raise ValueError("capacity must be at least one")
    if occupied < 0:
        raise ValueError("occupied beds cannot be negative")
    return occupied * 100.0 / capacity


def _validate_patient_sequence(
    connection: psycopg.Connection,
    event: ValidatedPatientEvent,
    calculated_at_utc: datetime,
) -> None:
    transition = event.transition
    row = connection.execute(
        "SELECT current_status FROM analytics_state WHERE patient_id = %s FOR UPDATE",
        (transition.patient_id,),
    ).fetchone()
    if row is None:
        if transition.previous_status is None:
            return
        if (
            transition.previous_status not in ACTIVE_STATUSES
            or transition.current_status
            not in ALLOWED_TRANSITIONS.get(transition.previous_status, frozenset())
        ):
            raise ValueError(
                f"Patient {transition.patient_id} has no analytics state for "
                f"previous status {transition.previous_status}"
            )
        connection.execute(
            """
            INSERT INTO analytics_state (
                patient_id, current_status, triage_level, arrival_time_simulated,
                last_event_id, updated_at_utc
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (
                transition.patient_id,
                transition.previous_status,
                transition.triage_level,
                transition.arrival_time_simulated,
                transition.event_id,
                calculated_at_utc,
            ),
        )
        LOGGER.warning(
            "Recovered missing prior analytics state from transition "
            "event_id=%s patient_id=%s previous_status=%s",
            transition.event_id,
            transition.patient_id,
            transition.previous_status,
        )
        return
    if row[0] != transition.previous_status:
        raise ValueError(
            f"Patient {transition.patient_id} state is {row[0]}, "
            f"event expects {transition.previous_status}"
        )


def _insert_processed_event(
    connection: psycopg.Connection, event: ValidatedPatientEvent
) -> bool:
    transition = event.transition
    result = connection.execute(
        """
        INSERT INTO processed_events (
            event_id, patient_id, simulated_at, emitted_at_utc,
            current_status, wait_time_minutes
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id
        """,
        (
            transition.event_id,
            transition.patient_id,
            transition.simulated_at,
            event.emitted_at_utc,
            transition.current_status,
            transition.wait_time_minutes,
        ),
    )
    return result.fetchone() is not None


def _update_patient_state(
    connection: psycopg.Connection,
    event: ValidatedPatientEvent,
    calculated_at_utc: datetime,
) -> None:
    transition = event.transition
    treatment_started = (
        transition.simulated_at
        if transition.current_status == "IN_TREATMENT"
        else None
    )
    connection.execute(
        """
        INSERT INTO analytics_state (
            patient_id, current_status, triage_level, arrival_time_simulated,
            treatment_started_simulated, last_event_id, updated_at_utc
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (patient_id) DO UPDATE SET
            current_status = EXCLUDED.current_status,
            triage_level = EXCLUDED.triage_level,
            arrival_time_simulated = EXCLUDED.arrival_time_simulated,
            treatment_started_simulated = CASE
                WHEN EXCLUDED.current_status = 'IN_TREATMENT'
                    THEN EXCLUDED.treatment_started_simulated
                ELSE analytics_state.treatment_started_simulated
            END,
            last_event_id = EXCLUDED.last_event_id,
            updated_at_utc = EXCLUDED.updated_at_utc
        """,
        (
            transition.patient_id,
            transition.current_status,
            transition.triage_level,
            transition.arrival_time_simulated,
            treatment_started,
            transition.event_id,
            calculated_at_utc,
        ),
    )


def _calculate_snapshot_values(
    connection: psycopg.Connection,
    simulated_at: datetime,
    config: AnalyticsConfig,
) -> SnapshotValues:
    state = connection.execute(
        """
        SELECT
            COUNT(*) FILTER (
                WHERE current_status = ANY(%s)
            )::INTEGER,
            COUNT(*) FILTER (
                WHERE current_status = 'WAITING'
            )::INTEGER,
            COUNT(*) FILTER (
                WHERE current_status = 'IN_TREATMENT'
            )::INTEGER
        FROM analytics_state
        """,
        (list(ACTIVE_STATUSES),),
    ).fetchone()
    active_count, waiting_count, occupied = state

    oldest_wait = connection.execute(
        """
        SELECT MAX(
            GREATEST(
                0,
                EXTRACT(EPOCH FROM (%s - arrival_time_simulated)) / 60.0
            )
        )
        FROM analytics_state
        WHERE current_status = 'WAITING'
        """,
        (simulated_at,),
    ).fetchone()[0]

    window = connection.execute(
        """
        SELECT
            COUNT(*) FILTER (WHERE current_status = 'ADMITTED')::INTEGER,
            COUNT(*) FILTER (WHERE current_status = 'DISCHARGED')::INTEGER,
            AVG(wait_time_minutes) FILTER (
                WHERE current_status = 'IN_TREATMENT'
                  AND wait_time_minutes IS NOT NULL
            )
        FROM processed_events
        WHERE simulated_at >= %s - (%s * INTERVAL '1 minute')
          AND simulated_at <= %s
        """,
        (
            simulated_at,
            config.rolling_window_minutes,
            simulated_at,
        ),
    ).fetchone()
    admission_count, discharge_count, rolling_average = window
    utilization = calculate_utilization(occupied, config.bed_capacity)
    congested = waiting_count >= config.congestion_threshold
    capacity_alert, reasons = calculate_alerts(
        occupied,
        config.bed_capacity,
        waiting_count,
        config.congestion_threshold,
        float(oldest_wait) if oldest_wait is not None else None,
        config.max_wait_minutes,
    )
    return SnapshotValues(
        active_patient_count=active_count,
        rolling_average_wait_minutes=(
            float(rolling_average) if rolling_average is not None else None
        ),
        treatment_beds_occupied=occupied,
        treatment_bed_capacity=config.bed_capacity,
        treatment_bed_utilization_percent=utilization,
        throughput_count=admission_count + discharge_count,
        admission_count=admission_count,
        discharge_count=discharge_count,
        waiting_patient_count=waiting_count,
        waiting_room_congested=congested,
        oldest_wait_minutes=(
            float(oldest_wait) if oldest_wait is not None else None
        ),
        capacity_alert=capacity_alert,
        alert_reasons=reasons,
    )


def persist_analytics_event(
    connection: psycopg.Connection,
    event: ValidatedPatientEvent,
    config: AnalyticsConfig,
    calculated_at_utc: datetime | None = None,
) -> int | None:
    calculated_at = calculated_at_utc or datetime.now(timezone.utc)
    if calculated_at.tzinfo is None or calculated_at.utcoffset() is None:
        raise ValueError("calculated_at_utc must be timezone-aware")

    with connection.transaction():
        if not _insert_processed_event(connection, event):
            return None

        _validate_patient_sequence(connection, event, calculated_at)
        _update_patient_state(connection, event, calculated_at)
        values = _calculate_snapshot_values(
            connection,
            event.transition.simulated_at,
            config,
        )
        latest_emitted = connection.execute(
            "SELECT MAX(emitted_at_utc) FROM processed_events"
        ).fetchone()[0]
        latency_seconds = (
            (calculated_at - latest_emitted).total_seconds()
            if latest_emitted is not None
            else None
        )
        result = connection.execute(
            """
            INSERT INTO metrics_snapshots (
                source_event_id,
                calculated_at_utc,
                simulated_at,
                latest_event_emitted_at_utc,
                pipeline_latency_seconds,
                active_patient_count,
                rolling_average_wait_minutes,
                treatment_beds_occupied,
                treatment_bed_capacity,
                treatment_bed_utilization_percent,
                throughput_count,
                admission_count,
                discharge_count,
                waiting_patient_count,
                waiting_room_congested,
                oldest_wait_minutes,
                capacity_alert,
                alert_reasons
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s::jsonb
            )
            RETURNING snapshot_id
            """,
            (
                event.transition.event_id,
                calculated_at,
                event.transition.simulated_at,
                latest_emitted,
                latency_seconds,
                values.active_patient_count,
                values.rolling_average_wait_minutes,
                values.treatment_beds_occupied,
                values.treatment_bed_capacity,
                values.treatment_bed_utilization_percent,
                values.throughput_count,
                values.admission_count,
                values.discharge_count,
                values.waiting_patient_count,
                values.waiting_room_congested,
                values.oldest_wait_minutes,
                values.capacity_alert,
                json.dumps(values.alert_reasons),
            ),
        )
        snapshot_id = result.fetchone()[0]
    return snapshot_id
