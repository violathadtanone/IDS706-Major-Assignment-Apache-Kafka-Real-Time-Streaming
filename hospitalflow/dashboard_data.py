from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

import psycopg
from psycopg.rows import dict_row

from hospitalflow.forecasting import MODEL_NAME


ACTIVE_STATUSES = ("ARRIVED", "TRIAGED", "WAITING", "IN_TREATMENT")
TREND_LIMIT = 360
FORECAST_HISTORY_LIMIT = 120
EVENT_FEED_LIMIT = 30
DashboardSection = Literal[
    "all", "summary", "live", "operations", "forecasts", "events"
]


@dataclass(frozen=True, slots=True)
class Freshness:
    state: Literal["live", "stale", "awaiting"]
    age_seconds: float | None


@dataclass(frozen=True, slots=True)
class DashboardData:
    latest_snapshot: dict[str, Any] | None
    trend: list[dict[str, Any]]
    status_distribution: list[dict[str, Any]]
    forecast_history: list[dict[str, Any]]
    forecasts: list[dict[str, Any]]
    evaluation: list[dict[str, Any]]
    event_feed: list[dict[str, Any]]


def format_patient_display_id(patient_id: str) -> str:
    digest = hashlib.blake2s(patient_id.encode("utf-8"), digest_size=6).hexdigest()
    return f"PT-{digest.upper()}"


def format_wait_minutes(value: Any) -> str:
    if value is None:
        return "—"
    minutes = float(value)
    if minutes < 0:
        return "Unavailable"
    tenths = round(minutes * 10)
    if tenths < 600:
        return f"{tenths / 10:,.1f} min"
    hours, remaining_tenths = divmod(tenths, 600)
    return f"{hours:,}h {remaining_tenths / 10:04.1f}m"


def classify_freshness(
    last_event_emitted_at_utc: datetime | None,
    now_utc: datetime,
    stale_after_seconds: int,
) -> Freshness:
    if stale_after_seconds < 1:
        raise ValueError("stale_after_seconds must be at least one")
    if now_utc.tzinfo is None or now_utc.utcoffset() is None:
        raise ValueError("now_utc must be timezone-aware")
    if last_event_emitted_at_utc is None:
        return Freshness("awaiting", None)
    if (
        last_event_emitted_at_utc.tzinfo is None
        or last_event_emitted_at_utc.utcoffset() is None
    ):
        raise ValueError("last_event_emitted_at_utc must be timezone-aware")
    age_seconds = max(
        0.0,
        (now_utc - last_event_emitted_at_utc).total_seconds(),
    )
    state: Literal["live", "stale"] = (
        "stale" if age_seconds > stale_after_seconds else "live"
    )
    return Freshness(state, age_seconds)


def _fetch_all(
    connection: psycopg.Connection[Any],
    query: str,
    params: tuple[Any, ...] = (),
) -> list[dict[str, Any]]:
    with connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(query, params)
        return list(cursor.fetchall())


def load_dashboard_data(
    connection: psycopg.Connection[Any],
    model_name: str = MODEL_NAME,
    trend_limit: int = TREND_LIMIT,
    forecast_history_limit: int = FORECAST_HISTORY_LIMIT,
    event_feed_limit: int = EVENT_FEED_LIMIT,
    section: DashboardSection = "all",
) -> DashboardData:
    for name, value in (
        ("trend_limit", trend_limit),
        ("forecast_history_limit", forecast_history_limit),
        ("event_feed_limit", event_feed_limit),
    ):
        if value < 1:
            raise ValueError(f"{name} must be at least one")

    naive_model_name = model_name + "_naive"
    latest_rows: list[dict[str, Any]] = []
    trend: list[dict[str, Any]] = []
    status_distribution: list[dict[str, Any]] = []
    forecast_history: list[dict[str, Any]] = []
    forecasts: list[dict[str, Any]] = []
    evaluation: list[dict[str, Any]] = []
    event_feed: list[dict[str, Any]] = []

    with connection.transaction():
        connection.execute("SET TRANSACTION READ ONLY")
        if section in ("all", "summary", "live"):
            latest_rows = _fetch_all(
                connection,
                """
                SELECT snapshot_id, calculated_at_utc, simulated_at,
                       latest_event_emitted_at_utc, pipeline_latency_seconds,
                       active_patient_count, waiting_patient_count,
                       rolling_average_wait_minutes, treatment_beds_occupied,
                       treatment_bed_capacity, treatment_bed_utilization_percent,
                       throughput_count, admission_count, discharge_count,
                       waiting_room_congested, oldest_wait_minutes,
                       capacity_alert, alert_reasons
                FROM metrics_snapshots
                ORDER BY calculated_at_utc DESC, snapshot_id DESC
                LIMIT 1
                """,
            )

        if section in ("all", "operations"):
            trend = _fetch_all(
                connection,
                """
                SELECT snapshot_id, simulated_at, active_patient_count,
                       waiting_patient_count, treatment_beds_occupied,
                       treatment_bed_capacity, treatment_bed_utilization_percent,
                       admission_count, discharge_count
                FROM (
                    SELECT snapshot_id, simulated_at, active_patient_count,
                           waiting_patient_count, treatment_beds_occupied,
                           treatment_bed_capacity,
                           treatment_bed_utilization_percent,
                           admission_count, discharge_count
                    FROM metrics_snapshots
                    WHERE simulated_at IS NOT NULL
                    ORDER BY snapshot_id DESC
                    LIMIT %s
                ) recent
                ORDER BY simulated_at, snapshot_id
                """,
                (trend_limit,),
            )
            status_distribution = _fetch_all(
                connection,
                """
                SELECT current_status, COUNT(*)::INTEGER AS patient_count
                FROM analytics_state
                WHERE current_status = ANY(%s)
                GROUP BY current_status
                ORDER BY CASE current_status
                    WHEN 'ARRIVED' THEN 1
                    WHEN 'TRIAGED' THEN 2
                    WHEN 'WAITING' THEN 3
                    WHEN 'IN_TREATMENT' THEN 4
                END
                """,
                (list(ACTIVE_STATUSES),),
            )

        if section in ("all", "forecasts"):
            forecast_history = _fetch_all(
                connection,
                """
                SELECT observed_at_simulated, average_wait_minutes,
                       is_carried_forward
                FROM (
                    SELECT observed_at_simulated, average_wait_minutes,
                           is_carried_forward
                    FROM forecast_observations
                    WHERE model_name = %s
                      AND average_wait_minutes IS NOT NULL
                    ORDER BY observed_at_simulated DESC
                    LIMIT %s
                ) recent
                ORDER BY observed_at_simulated
                """,
                (model_name, forecast_history_limit),
            )

        if section in ("all", "summary", "live", "forecasts"):
            forecasts = _fetch_all(
                connection,
                """
                WITH common_origin AS (
                    SELECT holt_15.origin_simulated_at
                    FROM wait_forecasts holt_15
                    JOIN wait_forecasts holt_30
                      ON holt_30.origin_simulated_at = holt_15.origin_simulated_at
                     AND holt_30.model_name = %s
                     AND holt_30.horizon_minutes = 30
                    JOIN wait_forecasts naive_15
                      ON naive_15.origin_simulated_at = holt_15.origin_simulated_at
                     AND naive_15.model_name = %s
                     AND naive_15.horizon_minutes = 15
                    JOIN wait_forecasts naive_30
                      ON naive_30.origin_simulated_at = holt_15.origin_simulated_at
                     AND naive_30.model_name = %s
                     AND naive_30.horizon_minutes = 30
                    WHERE holt_15.model_name = %s
                      AND holt_15.horizon_minutes = 15
                    ORDER BY holt_15.origin_simulated_at DESC
                    LIMIT 1
                )
                SELECT forecast.model_name, forecast.origin_simulated_at,
                       forecast.target_simulated_at, forecast.horizon_minutes,
                       forecast.predicted_wait_minutes,
                       forecast.actual_wait_minutes
                FROM wait_forecasts forecast
                JOIN common_origin
                  ON common_origin.origin_simulated_at =
                     forecast.origin_simulated_at
                WHERE forecast.model_name = ANY(%s)
                  AND forecast.horizon_minutes IN (15, 30)
                ORDER BY forecast.horizon_minutes, forecast.model_name
                """,
                (
                    model_name,
                    naive_model_name,
                    naive_model_name,
                    model_name,
                    [model_name, naive_model_name],
                ),
            )

        if section in ("all", "forecasts"):
            evaluation = _fetch_all(
                connection,
                """
                SELECT holt.horizon_minutes,
                       COUNT(*)::INTEGER AS sample_count,
                       AVG(holt.absolute_error) AS holt_mae,
                       SQRT(AVG(holt.squared_error)) AS holt_rmse,
                       AVG(naive.absolute_error) AS naive_mae,
                       SQRT(AVG(naive.squared_error)) AS naive_rmse
                FROM wait_forecasts holt
                JOIN wait_forecasts naive
                  ON naive.origin_simulated_at = holt.origin_simulated_at
                 AND naive.horizon_minutes = holt.horizon_minutes
                 AND naive.actual_wait_minutes = holt.actual_wait_minutes
                WHERE holt.model_name = %s
                  AND naive.model_name = %s
                  AND holt.horizon_minutes IN (15, 30)
                  AND holt.actual_wait_minutes IS NOT NULL
                  AND naive.actual_wait_minutes IS NOT NULL
                  AND holt.absolute_error IS NOT NULL
                  AND naive.absolute_error IS NOT NULL
                GROUP BY holt.horizon_minutes
                ORDER BY holt.horizon_minutes
                """,
                (model_name, naive_model_name),
            )

        if section in ("all", "live", "events"):
            event_feed = _fetch_all(
                connection,
                """
                SELECT patient_id, triage_level, previous_status, current_status,
                       simulated_at, wait_time_minutes, emitted_at_utc
                FROM raw_events
                ORDER BY emitted_at_utc DESC, event_id DESC
                LIMIT %s
                """,
                (event_feed_limit,),
            )

    return DashboardData(
        latest_snapshot=latest_rows[0] if latest_rows else None,
        trend=trend,
        status_distribution=status_distribution,
        forecast_history=forecast_history,
        forecasts=forecasts,
        evaluation=evaluation,
        event_feed=event_feed,
    )
