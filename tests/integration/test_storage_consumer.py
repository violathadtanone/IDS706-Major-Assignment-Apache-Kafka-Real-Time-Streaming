from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone

import pytest
import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from hospitalflow.events import PatientTransition, event_json
from hospitalflow.storage import StorageSettings, connect_database


pytestmark = pytest.mark.integration
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def _make_topic(admin: AdminClient) -> str:
    topic = f"hospitalflow-storage-test-{uuid.uuid4().hex[:12]}"
    admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    )[topic].result(timeout=15)
    return topic


def _make_payload(event_id: str, patient_id: str) -> str:
    timestamp = datetime(2026, 1, 1, 10, tzinfo=timezone.utc)
    transition = PatientTransition(
        event_id=event_id,
        patient_id=patient_id,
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


def _publish(topic: str, records: list[tuple[str, str]]) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for key, value in records:
        producer.produce(topic, key=key, value=value)
    remaining = producer.flush(15)
    assert remaining == 0


def _start_storage(topic: str, group_id: str) -> subprocess.Popen[str]:
    env = os.environ.copy()
    env["KAFKA_BOOTSTRAP_SERVERS"] = BOOTSTRAP_SERVERS
    env["KAFKA_TOPIC"] = topic
    env["KAFKA_GROUP_ID"] = group_id
    env.setdefault("POSTGRES_HOST", "postgres")
    return subprocess.Popen(
        [sys.executable, "-m", "hospitalflow.consumer"],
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
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if _committed_offset(group_id, topic) >= target:
            return
        time.sleep(0.2)
    raise AssertionError(f"consumer group did not commit offset {target}")


def _event_rows(connection: psycopg.Connection, event_ids: list[str]) -> list[tuple]:
    return connection.execute(
        """
        SELECT event_id, patient_id, emitted_at_utc, simulated_at, event_type,
               age_group, department, triage_level, previous_status,
               current_status, arrival_time_simulated, wait_time_minutes, payload
        FROM raw_events
        WHERE event_id = ANY(%s)
        ORDER BY event_id
        """,
        (event_ids,),
    ).fetchall()


def _stop_storage(process: subprocess.Popen[str]) -> str:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
    output, _ = process.communicate(timeout=15)
    assert process.returncode == 0, output
    return output


def test_storage_persists_deduplicates_and_recovers_offsets() -> None:
    if os.getenv("HOSPITALFLOW_RUN_KAFKA_INTEGRATION") != "1":
        pytest.skip("set HOSPITALFLOW_RUN_KAFKA_INTEGRATION=1 to run live Kafka tests")

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic = _make_topic(admin)
    group_id = f"hospital-storage-test-{uuid.uuid4().hex}"
    event_ids = [f"storage-test-{uuid.uuid4().hex}" for _ in range(4)]
    patient_ids = [f"patient-{uuid.uuid4().hex}" for _ in event_ids]
    payloads = [
        _make_payload(event_id, patient_id)
        for event_id, patient_id in zip(event_ids, patient_ids, strict=True)
    ]
    records = [
        (patient_ids[0], payloads[0]),
        (patient_ids[1], payloads[1]),
        (patient_ids[2], payloads[2]),
        (patient_ids[0], payloads[0]),
    ]
    settings = StorageSettings.from_env()
    connection = connect_database(settings)
    process: subprocess.Popen[str] | None = None
    restarted: subprocess.Popen[str] | None = None
    try:
        before_total = connection.execute(
            "SELECT count(*) FROM raw_events"
        ).fetchone()[0]
        assert _event_rows(connection, event_ids) == []
        _publish(topic, records)

        process = _start_storage(topic, group_id)
        _wait_for_offset(group_id, topic, 4)
        after_rows = _event_rows(connection, event_ids)
        after_total = connection.execute(
            "SELECT count(*) FROM raw_events"
        ).fetchone()[0]
        assert after_total == before_total + 3
        assert len(after_rows) == 3

        expected = {
            payload["event_id"]: payload
            for payload in map(json.loads, payloads[:3])
        }
        for row in after_rows:
            payload = expected[row[0]]
            assert row[1] == payload["patient_id"]
            assert row[2] == datetime.fromisoformat(
                payload["emitted_at_utc"].replace("Z", "+00:00")
            )
            assert row[3] == datetime.fromisoformat(
                payload["simulated_at"].replace("Z", "+00:00")
            )
            assert row[4:12] == (
                payload["event_type"],
                payload["age_group"],
                payload["department"],
                payload["triage_level"],
                payload["previous_status"],
                payload["current_status"],
                datetime.fromisoformat(
                    payload["arrival_time_simulated"].replace("Z", "+00:00")
                ),
                payload["wait_time_minutes"],
            )
            assert row[12] == payload

        first_output = _stop_storage(process)
        process = None
        assert all(event_id in first_output for event_id in event_ids[:3])

        restarted = _start_storage(topic, group_id)
        _publish(topic, [(patient_ids[3], payloads[3])])
        _wait_for_offset(group_id, topic, 5)
        after_restart_rows = _event_rows(connection, event_ids)
        assert len(after_restart_rows) == 4
        assert connection.execute("SELECT count(*) FROM raw_events").fetchone()[0] == (
            before_total + 4
        )
        restart_output = _stop_storage(restarted)
        restarted = None
        assert event_ids[3] in restart_output
        assert not any(event_id in restart_output for event_id in event_ids[:3])
    finally:
        for child in (process, restarted):
            if child is not None:
                if child.poll() is None:
                    child.send_signal(signal.SIGTERM)
                child.communicate(timeout=15)
        connection.execute(
            "DELETE FROM raw_events WHERE event_id = ANY(%s)",
            (event_ids,),
        )
        connection.commit()
        connection.close()
        admin.delete_topics([topic], request_timeout=15)[topic].result(timeout=20)
