from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any


@dataclass(frozen=True, slots=True)
class RetentionSettings:
    raw_event_days: int = 30
    deduplication_days: int = 7
    snapshot_days: int = 30
    terminal_state_days: int = 30
    batch_size: int = 2000
    interval_seconds: int = 86400

    def __post_init__(self) -> None:
        if min(
            self.raw_event_days,
            self.deduplication_days,
            self.snapshot_days,
            self.terminal_state_days,
            self.batch_size,
            self.interval_seconds,
        ) < 1:
            raise ValueError("retention settings must be positive")
        if self.deduplication_days < 4:
            raise ValueError(
                "deduplication retention must exceed Kafka's 72-hour retention"
            )

    @classmethod
    def from_env(cls) -> RetentionSettings:
        return cls(
            raw_event_days=int(os.getenv("HOSPITALFLOW_RAW_EVENT_RETENTION_DAYS", "30")),
            deduplication_days=int(
                os.getenv("HOSPITALFLOW_DEDUPE_RETENTION_DAYS", "7")
            ),
            snapshot_days=int(os.getenv("HOSPITALFLOW_SNAPSHOT_RETENTION_DAYS", "30")),
            terminal_state_days=int(
                os.getenv("HOSPITALFLOW_TERMINAL_STATE_RETENTION_DAYS", "30")
            ),
            batch_size=int(os.getenv("HOSPITALFLOW_RETENTION_BATCH_SIZE", "2000")),
            interval_seconds=int(
                os.getenv("HOSPITALFLOW_RETENTION_INTERVAL_SECONDS", "86400")
            ),
        )


def _delete_batch(
    connection: Any,
    table: str,
    timestamp_column: str,
    cutoff: datetime,
    batch_size: int,
    predicate: str = "",
) -> int:
    result = connection.execute(
        f"""
        WITH expired AS (
            SELECT ctid AS row_id
            FROM {table}
            WHERE {timestamp_column} < %s
              {predicate}
            ORDER BY {timestamp_column}, ctid
            LIMIT %s
        )
        DELETE FROM {table} AS target
        USING expired
        WHERE target.ctid = expired.row_id
        """,
        (cutoff, batch_size),
    )
    return result.rowcount


def purge_expired_records(
    connection: Any,
    settings: RetentionSettings,
    now: datetime | None = None,
) -> dict[str, int]:
    at = now or datetime.now(timezone.utc)
    if at.tzinfo is None or at.utcoffset() is None:
        raise ValueError("retention time must be timezone-aware")

    cutoffs = {
        "raw_events": at - timedelta(days=settings.raw_event_days),
        "processed_events": at - timedelta(days=settings.deduplication_days),
        "metrics_snapshots": at - timedelta(days=settings.snapshot_days),
        "terminal_analytics_state": at
        - timedelta(days=settings.terminal_state_days),
        "forecast_observations": at - timedelta(days=settings.snapshot_days),
        "wait_forecasts": at - timedelta(days=settings.snapshot_days),
    }

    def delete_expired(
        table: str,
        timestamp_column: str,
        cutoff: datetime,
        predicate: str = "",
    ) -> int:
        deleted_count = 0
        while True:
            with connection.transaction():
                batch_count = _delete_batch(
                    connection,
                    table,
                    timestamp_column,
                    cutoff,
                    settings.batch_size,
                    predicate,
                )
            deleted_count += batch_count
            if batch_count < settings.batch_size:
                return deleted_count

    deleted = {
        "wait_forecasts": delete_expired(
            "wait_forecasts", "created_at_utc", cutoffs["wait_forecasts"]
        ),
        "forecast_observations": delete_expired(
            "forecast_observations",
            "recorded_at_utc",
            cutoffs["forecast_observations"],
        ),
        "metrics_snapshots": delete_expired(
            "metrics_snapshots",
            "calculated_at_utc",
            cutoffs["metrics_snapshots"],
        ),
        "raw_events": delete_expired(
            "raw_events", "emitted_at_utc", cutoffs["raw_events"]
        ),
        "processed_events": delete_expired(
            "processed_events", "processed_at_utc", cutoffs["processed_events"]
        ),
        "terminal_analytics_state": delete_expired(
            "analytics_state",
            "updated_at_utc",
            cutoffs["terminal_analytics_state"],
            "AND current_status IN ('ADMITTED', 'DISCHARGED')",
        ),
    }
    return deleted
