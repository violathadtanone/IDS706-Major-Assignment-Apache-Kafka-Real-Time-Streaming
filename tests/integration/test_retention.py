from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from hospitalflow.retention import RetentionSettings, purge_expired_records
from hospitalflow.storage import StorageSettings, connect_database


pytestmark = pytest.mark.integration


def test_retention_preserves_active_state_and_recent_replay_keys() -> None:
    if os.getenv("HOSPITALFLOW_RUN_KAFKA_INTEGRATION") != "1":
        pytest.skip("set HOSPITALFLOW_RUN_KAFKA_INTEGRATION=1 to run live database tests")

    suffix = uuid.uuid4().hex
    old_event_id = f"retention-old-{suffix}"
    recent_event_id = f"retention-recent-{suffix}"
    active_patient_id = f"retention-active-{suffix}"
    terminal_patient_id = f"retention-terminal-{suffix}"
    now = datetime.now(timezone.utc)
    old = now - timedelta(days=40)
    recent = now - timedelta(days=1)
    settings = StorageSettings.from_env()
    connection = connect_database(settings)
    try:
        with connection.transaction():
            for event_id, event_time in (
                (old_event_id, old),
                (recent_event_id, recent),
            ):
                connection.execute(
                    """
                    INSERT INTO raw_events (
                        event_id, patient_id, emitted_at_utc, simulated_at,
                        event_type, current_status, arrival_time_simulated, payload
                    )
                    VALUES (%s, %s, %s, %s, 'patient_status_transition',
                            'ARRIVED', %s, '{}'::jsonb)
                    """,
                    (
                        event_id,
                        event_id,
                        event_time,
                        event_time,
                        event_time,
                    ),
                )
                connection.execute(
                    """
                    INSERT INTO processed_events (
                        event_id, processed_at_utc
                    )
                    VALUES (%s, %s)
                    """,
                    (event_id, event_time),
                )
            for patient_id, status in (
                (active_patient_id, "WAITING"),
                (terminal_patient_id, "DISCHARGED"),
            ):
                connection.execute(
                    """
                    INSERT INTO analytics_state (
                        patient_id, current_status, arrival_time_simulated,
                        last_event_id, updated_at_utc
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (
                        patient_id,
                        status,
                        old,
                        f"state-{patient_id}",
                        old,
                    ),
                )

        deleted = purge_expired_records(
            connection,
            RetentionSettings(batch_size=100),
            now=now,
        )

        assert deleted["raw_events"] >= 1
        assert deleted["processed_events"] >= 1
        assert deleted["terminal_analytics_state"] >= 1
        assert connection.execute(
            "SELECT count(*) FROM raw_events WHERE event_id = %s",
            (old_event_id,),
        ).fetchone()[0] == 0
        assert connection.execute(
            "SELECT count(*) FROM raw_events WHERE event_id = %s",
            (recent_event_id,),
        ).fetchone()[0] == 1
        assert connection.execute(
            "SELECT count(*) FROM processed_events WHERE event_id = %s",
            (recent_event_id,),
        ).fetchone()[0] == 1
        assert connection.execute(
            "SELECT current_status FROM analytics_state WHERE patient_id = %s",
            (active_patient_id,),
        ).fetchone()[0] == "WAITING"
        assert connection.execute(
            "SELECT count(*) FROM analytics_state WHERE patient_id = %s",
            (terminal_patient_id,),
        ).fetchone()[0] == 0
    finally:
        connection.rollback()
        with connection.transaction():
            connection.execute(
                "DELETE FROM raw_events WHERE event_id = ANY(%s)",
                ([old_event_id, recent_event_id],),
            )
            connection.execute(
                "DELETE FROM processed_events WHERE event_id = ANY(%s)",
                ([old_event_id, recent_event_id],),
            )
            connection.execute(
                "DELETE FROM analytics_state WHERE patient_id = ANY(%s)",
                ([active_patient_id, terminal_patient_id],),
            )
        connection.close()
