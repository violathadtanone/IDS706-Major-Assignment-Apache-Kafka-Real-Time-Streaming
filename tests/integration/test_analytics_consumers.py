from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import psycopg
import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from hospitalflow.events import PatientTransition, event_json
from hospitalflow.forecasting import evaluation_metrics
from hospitalflow.storage import StorageSettings, connect_database


pytestmark = pytest.mark.integration
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
BASE_SIMULATED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _make_topic(admin: AdminClient) -> str:
    topic = f"hospitalflow-analytics-test-{uuid.uuid4().hex[:12]}"
    admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    )[topic].result(timeout=15)
    return topic


def _patient_records(
    patient_id: str,
    arrival_minute: int,
    transitions: list[tuple[str, int, float | None]],
    event_prefix: str,
) -> list[tuple[str, str, str]]:
    previous_status: str | None = None
    records: list[tuple[str, str, str]] = []
    arrival_at = BASE_SIMULATED_AT + timedelta(minutes=arrival_minute)
    for sequence, (status, minute, wait_time) in enumerate(transitions, start=1):
        event_id = f"{event_prefix}-{patient_id}-{sequence}"
        transition = PatientTransition(
            event_id=event_id,
            patient_id=patient_id,
            simulated_at=BASE_SIMULATED_AT + timedelta(minutes=minute),
            age_group="18-64",
            department="Emergency",
            triage_level=3,
            previous_status=previous_status,
            current_status=status,
            arrival_time_simulated=arrival_at,
            wait_time_minutes=wait_time,
        )
        records.append(
            (
                patient_id,
                event_id,
                event_json(transition, datetime.now(timezone.utc)),
            )
        )
        previous_status = status
    return records


def _make_records(event_prefix: str) -> list[tuple[str, str, str]]:
    records: list[tuple[str, str, str]] = []
    patients = (
        ("patient-b", 0, [("ARRIVED", 0, None), ("TRIAGED", 1, None),
                         ("WAITING", 2, None),
                         ("IN_TREATMENT", 100, 100.0)]),
        ("patient-f", 0, [("ARRIVED", 0, None), ("TRIAGED", 1, None),
                         ("WAITING", 2, None)]),
        ("patient-a", 30, [("ARRIVED", 30, None), ("TRIAGED", 31, None),
                           ("WAITING", 32, None),
                           ("IN_TREATMENT", 50, 20.0),
                           ("DISCHARGED", 55, None)]),
        ("patient-c", 30, [("ARRIVED", 30, None), ("TRIAGED", 31, None),
                           ("WAITING", 32, None),
                           ("IN_TREATMENT", 60, 30.0),
                           ("ADMITTED", 90, None)]),
        ("patient-d", 25, [("ARRIVED", 25, None), ("TRIAGED", 26, None),
                           ("WAITING", 27, None),
                           ("IN_TREATMENT", 65, 40.0),
                           ("ADMITTED", 70, None)]),
        ("patient-e", 30, [("ARRIVED", 30, None), ("TRIAGED", 31, None),
                           ("WAITING", 32, None),
                           ("IN_TREATMENT", 80, 50.0),
                           ("DISCHARGED", 110, None)]),
        ("patient-g", 115, [("ARRIVED", 115, None), ("TRIAGED", 116, None),
                            ("WAITING", 117, None)]),
        ("patient-h", 120, [("ARRIVED", 120, None)]),
    )
    for patient_suffix, arrival_minute, transitions in patients:
        records.extend(
            _patient_records(
                f"{event_prefix}-{patient_suffix}",
                arrival_minute,
                transitions,
                event_prefix,
            )
        )
    return sorted(
        records,
        key=lambda record: json.loads(record[2])["simulated_at"],
    )


def _publish(topic: str, records: list[tuple[str, str, str]]) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for key, _event_id, value in records:
        producer.produce(topic, key=key, value=value)
    remaining = producer.flush(20)
    assert remaining == 0


def _start_consumer(
    module: str,
    topic: str,
    group_id: str,
    extra_env: dict[str, str] | None = None,
) -> subprocess.Popen[str]:
    env = os.environ.copy()
    env.update(
        {
            "KAFKA_BOOTSTRAP_SERVERS": BOOTSTRAP_SERVERS,
            "KAFKA_TOPIC": topic,
            "KAFKA_GROUP_ID": group_id,
        }
    )
    env.setdefault("POSTGRES_HOST", "postgres")
    if extra_env:
        env.update(extra_env)
    return subprocess.Popen(
        [sys.executable, "-m", module],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
    )


def _committed_offset(group_id: str, topic: str) -> int:
    observer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": group_id,
            "enable.auto.commit": False,
        }
    )
    try:
        committed = observer.committed(
            [TopicPartition(topic, 0)],
            timeout=1,
        )
        return committed[0].offset
    finally:
        observer.close()


def _wait_for_offset(group_id: str, topic: str, target: int) -> None:
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        if _committed_offset(group_id, topic) >= target:
            return
        time.sleep(0.2)
    raise AssertionError(f"consumer group {group_id} did not commit offset {target}")


def _stop_consumer(process: subprocess.Popen[str]) -> str:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
    output, _ = process.communicate(timeout=20)
    assert process.returncode == 0, output
    return output


def _wait_for_forecasts(
    connection: psycopg.Connection,
    event_ids: list[str],
    timeout_seconds: int = 35,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        processed = connection.execute(
            """
            SELECT COUNT(*)
            FROM metrics_snapshots
            WHERE source_event_id = ANY(%s)
              AND forecast_processed_at_utc IS NOT NULL
            """,
            (event_ids,),
        ).fetchone()[0]
        if processed == len(event_ids):
            return
        time.sleep(0.25)
    raise AssertionError("forecast worker did not process test snapshots")


def _cleanup_database(
    connection: psycopg.Connection,
    event_ids: list[str],
    patient_ids: list[str],
    model_name: str,
) -> None:
    connection.rollback()
    with connection.transaction():
        connection.execute(
            "DELETE FROM metrics_snapshots WHERE source_event_id = ANY(%s)",
            (event_ids,),
        )
        connection.execute(
            "DELETE FROM processed_events WHERE event_id = ANY(%s)",
            (event_ids,),
        )
        connection.execute(
            "DELETE FROM raw_events WHERE event_id = ANY(%s)",
            (event_ids,),
        )
        connection.execute(
            "DELETE FROM analytics_state WHERE patient_id = ANY(%s)",
            (patient_ids,),
        )
        connection.execute(
            "DELETE FROM forecast_model_state WHERE model_name = %s",
            (model_name,),
        )


def test_analytics_persists_metrics_forecasts_and_recovers_offsets() -> None:
    if os.getenv("HOSPITALFLOW_RUN_KAFKA_INTEGRATION") != "1":
        pytest.skip("set HOSPITALFLOW_RUN_KAFKA_INTEGRATION=1 to run live Kafka tests")

    run_id = uuid.uuid4().hex
    event_prefix = f"analytics-test-{run_id}"
    model_name = f"holt-test-{run_id}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic = _make_topic(admin)
    storage_group = f"hospital-storage-test-{run_id}"
    analytics_group = f"hospital-analytics-test-{run_id}"
    records = _make_records(event_prefix)
    unique_event_ids = [record[1] for record in records]
    all_event_ids = list(unique_event_ids)
    patient_ids = sorted({record[0] for record in records})
    duplicate = next(
        record for record in records if record[1].endswith("patient-d-5")
    )
    records_with_duplicate = [*records, duplicate]
    settings = StorageSettings.from_env()
    connection = connect_database(settings)
    snapshot_start = connection.execute(
        "SELECT COALESCE(MAX(snapshot_id), 0) + 1 FROM metrics_snapshots"
    ).fetchone()[0]
    processes: list[subprocess.Popen[str]] = []
    restarted_analytics: subprocess.Popen[str] | None = None
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    try:
        assert connection.execute(
            "SELECT COUNT(*) FROM analytics_state WHERE patient_id = ANY(%s)",
            (patient_ids,),
        ).fetchone()[0] == 0
        extra_env = {
            "HOSPITALFLOW_BED_CAPACITY": "2",
            "HOSPITALFLOW_CONGESTION_THRESHOLD": "2",
            "HOSPITALFLOW_MAX_WAIT_MINUTES": "60",
            "HOSPITALFLOW_FORECAST_MODEL_NAME": model_name,
            "HOSPITALFLOW_FORECAST_FROM_SNAPSHOT_ID": str(snapshot_start),
        }
        processes.append(
            _start_consumer(
                "hospitalflow.consumer",
                topic,
                storage_group,
            )
        )
        processes.append(
            _start_consumer(
                "hospitalflow.analytics_consumer",
                topic,
                analytics_group,
                extra_env,
            )
        )
        _publish(topic, records_with_duplicate)
        expected_offset = len(records_with_duplicate)
        _wait_for_offset(storage_group, topic, expected_offset)
        _wait_for_offset(analytics_group, topic, expected_offset)
        _wait_for_forecasts(connection, unique_event_ids)

        assert connection.execute(
            "SELECT COUNT(*) FROM raw_events WHERE event_id = ANY(%s)",
            (unique_event_ids,),
        ).fetchone()[0] == len(unique_event_ids)
        assert connection.execute(
            "SELECT COUNT(*) FROM processed_events WHERE event_id = ANY(%s)",
            (unique_event_ids,),
        ).fetchone()[0] == len(unique_event_ids)
        assert connection.execute(
            "SELECT COUNT(*) FROM metrics_snapshots WHERE source_event_id = ANY(%s)",
            (unique_event_ids,),
        ).fetchone()[0] == len(unique_event_ids)

        expected_snapshot_event = next(
            record[1]
            for record in records
            if record[0] == f"{event_prefix}-patient-e"
            and json.loads(record[2])["current_status"] == "IN_TREATMENT"
        )
        snapshot = connection.execute(
            """
            SELECT active_patient_count, waiting_patient_count,
                   treatment_beds_occupied, treatment_bed_capacity,
                   treatment_bed_utilization_percent,
                   rolling_average_wait_minutes, throughput_count,
                   admission_count, discharge_count, oldest_wait_minutes,
                   waiting_room_congested, capacity_alert, alert_reasons,
                   pipeline_latency_seconds
            FROM metrics_snapshots
            WHERE source_event_id = %s
            """,
            (expected_snapshot_event,),
        ).fetchone()
        assert snapshot[:9] == (4, 2, 2, 2, 100, 35, 2, 1, 1)
        assert float(snapshot[9]) == 80
        assert snapshot[10:12] == (True, True)
        assert snapshot[12] == [
            "treatment_beds_full",
            "waiting_room_congestion",
            "oldest_wait_exceeded",
        ]
        assert snapshot[13] is not None and snapshot[13] >= 0
        initial_snapshot = connection.execute(
            """
            SELECT rolling_average_wait_minutes, waiting_patient_count,
                   treatment_beds_occupied, capacity_alert
            FROM metrics_snapshots
            WHERE source_event_id = %s
            """,
            (records[0][1],),
        ).fetchone()
        assert initial_snapshot == (None, 0, 0, False)

        evaluation = evaluation_metrics(connection, model_name)
        baseline_evaluation = evaluation_metrics(
            connection, model_name + "_naive"
        )
        assert evaluation[15].count > 0
        assert evaluation[30].count > 0
        assert evaluation[15].mae is not None and evaluation[15].mae >= 0
        assert evaluation[30].rmse is not None and evaluation[30].rmse >= 0
        assert baseline_evaluation[15].count > 0
        assert baseline_evaluation[30].count > 0
        assert baseline_evaluation[15].mae is not None
        assert baseline_evaluation[30].rmse is not None
        forecasts = connection.execute(
            """
            SELECT model_name, horizon_minutes, predicted_wait_minutes,
                   target_simulated_at, actual_wait_minutes
            FROM wait_forecasts
            WHERE model_name IN (%s, %s)
            ORDER BY origin_simulated_at DESC, model_name, horizon_minutes
            LIMIT 8
            """,
            (model_name, model_name + "_naive"),
        ).fetchall()
        assert forecasts
        assert all(float(row[2]) >= 0 for row in forecasts)

        before_restart_count = connection.execute(
            "SELECT observation_count FROM forecast_model_state WHERE model_name = %s",
            (model_name,),
        ).fetchone()[0]
        analytics_output = _stop_consumer(processes.pop())
        storage_output = _stop_consumer(processes.pop())
        assert duplicate[1] in analytics_output
        assert all(event_id in storage_output for event_id in unique_event_ids[:3])

        restart_record = _patient_records(
            f"{event_prefix}-patient-h",
            120,
            [("ARRIVED", 120, None), ("TRIAGED", 121, None)],
            event_prefix + "-restart",
        )[1]
        all_event_ids.append(restart_record[1])
        _publish(topic, [restart_record])
        restarted_analytics = _start_consumer(
            "hospitalflow.analytics_consumer",
            topic,
            analytics_group,
            extra_env,
        )
        restarted_storage = _start_consumer(
            "hospitalflow.consumer",
            topic,
            storage_group,
        )
        processes.extend([restarted_analytics, restarted_storage])
        _wait_for_offset(storage_group, topic, expected_offset + 1)
        _wait_for_offset(analytics_group, topic, expected_offset + 1)
        _wait_for_forecasts(connection, all_event_ids)
        assert connection.execute(
            "SELECT current_status FROM analytics_state WHERE patient_id = %s",
            (f"{event_prefix}-patient-h",),
        ).fetchone()[0] == "TRIAGED"
        assert connection.execute(
            "SELECT COUNT(*) FROM raw_events WHERE event_id = ANY(%s)",
            (all_event_ids,),
        ).fetchone()[0] == len(all_event_ids)
        assert connection.execute(
            "SELECT COUNT(*) FROM metrics_snapshots WHERE source_event_id = ANY(%s)",
            (all_event_ids,),
        ).fetchone()[0] == len(all_event_ids)
        after_restart_count = connection.execute(
            "SELECT observation_count FROM forecast_model_state WHERE model_name = %s",
            (model_name,),
        ).fetchone()[0]
        assert after_restart_count > before_restart_count

        analytics_output = _stop_consumer(restarted_analytics)
        processes.remove(restarted_analytics)
        storage_restart_output = _stop_consumer(restarted_storage)
        processes.remove(restarted_storage)
        assert restart_record[1] in analytics_output
        assert not any(event_id in analytics_output for event_id in unique_event_ids)
        assert restart_record[1] in storage_restart_output
        assert not any(
            event_id in storage_restart_output for event_id in unique_event_ids
        )
    finally:
        for process in processes:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
            process.communicate(timeout=20)
        if restarted_analytics is not None and restarted_analytics.poll() is None:
            restarted_analytics.send_signal(signal.SIGTERM)
            restarted_analytics.communicate(timeout=20)
        _cleanup_database(connection, all_event_ids, patient_ids, model_name)
        connection.close()
        admin.delete_topics([topic], request_timeout=15)[topic].result(timeout=20)
