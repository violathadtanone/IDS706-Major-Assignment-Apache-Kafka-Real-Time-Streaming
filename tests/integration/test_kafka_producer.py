from __future__ import annotations

import json
import os
import re
import signal
import subprocess
import sys
import time
import uuid
from collections import Counter
from datetime import datetime

import pytest
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic

from hospitalflow.events import ALLOWED_TRANSITIONS, REQUIRED_FIELDS


pytestmark = pytest.mark.integration
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def _make_topic(admin: AdminClient) -> str:
    topic = f"hospitalflow-test-{uuid.uuid4().hex[:12]}"
    admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)]
    )[topic].result(timeout=15)
    return topic


def _delete_topic(admin: AdminClient, topic: str) -> None:
    admin.delete_topics([topic], request_timeout=15)[topic].result(timeout=20)


def _start_consumer(topic: str) -> Consumer:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"hospitalflow-test-{uuid.uuid4().hex}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])
    consumer.poll(0)
    return consumer


def _start_producer(topic: str, *args: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "hospitalflow.producer",
            "--topic",
            topic,
            *args,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _read_message(consumer: Consumer) -> dict[str, object] | None:
    message = consumer.poll(0.25)
    if message is None:
        return None
    if message.error():
        raise AssertionError(f"Kafka consumer error: {message.error()}")
    payload = json.loads(message.value())
    assert message.key().decode() == payload["patient_id"]
    assert set(payload) == REQUIRED_FIELDS
    assert payload["current_status"] in ALLOWED_TRANSITIONS[
        payload["previous_status"]
    ]
    return payload


def _collect_until_exit(
    consumer: Consumer, process: subprocess.Popen[str], duration: float
) -> tuple[list[dict[str, object]], str, str]:
    records: list[dict[str, object]] = []
    deadline = time.monotonic() + duration + 45
    quiet_since: float | None = None

    while time.monotonic() < deadline:
        payload = _read_message(consumer)
        if payload is not None:
            records.append(payload)
            quiet_since = None
        elif process.poll() is not None:
            quiet_since = quiet_since or time.monotonic()
            if time.monotonic() - quiet_since >= 2:
                break

    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        process.wait(timeout=40)
        raise AssertionError("producer exceeded its duration timeout")
    stdout, stderr = process.communicate(timeout=10)
    assert process.returncode == 0, f"producer failed:\n{stdout}\n{stderr}"
    return records, stdout, stderr


def _assert_stream_consistent(
    records: list[dict[str, object]], bed_capacity: int
) -> tuple[Counter[str], int, int, int]:
    assert records
    event_ids = [record["event_id"] for record in records]
    assert len(event_ids) == len(set(event_ids))
    counts: Counter[str] = Counter()
    last_status: dict[str, str] = {}
    patient_facts: dict[str, tuple[object, object, object]] = {}
    occupied: set[str] = set()
    max_occupied = 0
    completed: set[str] = set()

    for record in records:
        patient_id = str(record["patient_id"])
        current_status = str(record["current_status"])
        counts[current_status] += 1
        assert record["previous_status"] == last_status.get(patient_id)
        assert current_status in ALLOWED_TRANSITIONS[
            last_status.get(patient_id)
        ]
        facts = (
            record["age_group"],
            record["triage_level"],
            record["arrival_time_simulated"],
        )
        if patient_id in patient_facts:
            assert patient_facts[patient_id] == facts
        patient_facts[patient_id] = facts

        if current_status == "IN_TREATMENT":
            assert patient_id not in occupied
            arrival = datetime.fromisoformat(
                str(record["arrival_time_simulated"]).replace("Z", "+00:00")
            )
            treatment_start = datetime.fromisoformat(
                str(record["simulated_at"]).replace("Z", "+00:00")
            )
            wait = float(record["wait_time_minutes"])
            assert wait >= 0
            assert abs((treatment_start - arrival).total_seconds() / 60 - wait) < 0.01
            occupied.add(patient_id)
            max_occupied = max(max_occupied, len(occupied))
        elif current_status in {"ADMITTED", "DISCHARGED"}:
            assert patient_id in occupied
            occupied.remove(patient_id)
            completed.add(patient_id)

        assert len(occupied) <= bed_capacity
        last_status[patient_id] = current_status

    assert max_occupied <= bed_capacity
    return counts, len(patient_facts), len(completed), max_occupied


def _assert_delivery_summary(stderr: str, message_count: int) -> None:
    match = re.search(r"generated=(\d+) delivered=(\d+)", stderr)
    assert match is not None, f"producer delivery summary missing:\n{stderr}"
    generated, delivered = (int(value) for value in match.groups())
    assert generated == delivered == message_count


def test_five_minute_continuous_generation_and_delivery() -> None:
    if os.getenv("HOSPITALFLOW_RUN_KAFKA_INTEGRATION") != "1":
        pytest.skip("set HOSPITALFLOW_RUN_KAFKA_INTEGRATION=1 to run live Kafka tests")
    duration = 300.0
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic = _make_topic(admin)
    consumer = _start_consumer(topic)
    process: subprocess.Popen[str] | None = None

    try:
        process = _start_producer(
            topic,
            "--duration-seconds",
            str(duration),
            "--scenario",
            "normal",
            "--seed",
            "42",
        )
        started = time.monotonic()
        records, stdout, stderr = _collect_until_exit(consumer, process, duration)
        del stdout
        elapsed = time.monotonic() - started
        counts, unique_patients, completed, max_occupied = _assert_stream_consistent(
            records, 6
        )

        emitted = [
            datetime.fromisoformat(
                str(record["emitted_at_utc"]).replace("Z", "+00:00")
            )
            for record in records
        ]
        span_seconds = (max(emitted) - min(emitted)).total_seconds()
        minute_buckets = {
            int((timestamp - min(emitted)).total_seconds() // 60)
            for timestamp in emitted
        }
        assert elapsed >= duration
        assert span_seconds >= 240
        assert len(minute_buckets) >= 4
        assert completed > 0
        assert {"ARRIVED", "TRIAGED", "WAITING", "IN_TREATMENT"} <= set(counts)
        assert {"ADMITTED", "DISCHARGED"} <= set(counts)
        assert "Stopped:" in stderr
        _assert_delivery_summary(stderr, len(records))
        print(
            f"elapsed={elapsed:.1f}s events={len(records)} "
            f"unique_patients={unique_patients} completed={completed} "
            f"status_counts={dict(sorted(counts.items()))} "
            f"max_beds_occupied={max_occupied}"
        )
        print(
            "representative_event="
            + json.dumps(records[0], separators=(",", ":"), sort_keys=True)
        )
    finally:
        if process is not None and process.poll() is None:
            process.send_signal(signal.SIGTERM)
            process.wait(timeout=40)
        consumer.close()
        _delete_topic(admin, topic)


def test_sigterm_flushes_published_messages() -> None:
    if os.getenv("HOSPITALFLOW_RUN_KAFKA_INTEGRATION") != "1":
        pytest.skip("set HOSPITALFLOW_RUN_KAFKA_INTEGRATION=1 to run live Kafka tests")
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    topic = _make_topic(admin)
    consumer = _start_consumer(topic)
    process = _start_producer(topic, "--scenario", "normal", "--seed", "13")
    records: list[dict[str, object]] = []

    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and process.poll() is None:
            payload = _read_message(consumer)
            if payload is not None:
                records.append(payload)
                process.send_signal(signal.SIGTERM)
                break

        process.wait(timeout=40)
        quiet_since = time.monotonic()
        while time.monotonic() - quiet_since < 2:
            payload = _read_message(consumer)
            if payload is not None:
                records.append(payload)
                quiet_since = time.monotonic()
        stdout, stderr = process.communicate(timeout=10)

        assert records
        assert process.returncode == 0, f"producer failed:\n{stdout}\n{stderr}"
        assert "Received signal" in stderr
        assert "Stopped:" in stderr
        _assert_delivery_summary(stderr, len(records))
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
            process.wait(timeout=40)
        consumer.close()
        _delete_topic(admin, topic)
