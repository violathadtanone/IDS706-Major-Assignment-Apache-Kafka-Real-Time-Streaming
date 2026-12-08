import json
from datetime import datetime, timezone

import pytest

from hospitalflow.events import PatientTransition
from hospitalflow.producer import (
    KafkaDeliveryError,
    KafkaPublisher,
    ProducerSettings,
    run_producer,
)


class _FakeKafkaProducer:
    def __init__(self, delivery_error: str | None = None) -> None:
        self.pending: list[tuple[dict[str, object], object]] = []
        self.messages: list[dict[str, object]] = []
        self.delivery_error = delivery_error

    def produce(self, topic: str, **kwargs: object) -> None:
        self.pending.append(({"topic": topic, **kwargs}, kwargs["on_delivery"]))

    def poll(self, _timeout: float) -> int:
        del _timeout
        if self.pending:
            message, callback = self.pending.pop(0)
            self.messages.append(message)
            error = self.delivery_error
            callback(error, None)  # type: ignore[operator]
        return 0

    def flush(self, _timeout: float) -> int:
        del _timeout
        while self.pending:
            self.poll(0)
        return 0


def test_publisher_uses_patient_key_and_reports_delivery_failure() -> None:
    transition = PatientTransition(
        event_id="event-1",
        patient_id="patient-1",
        simulated_at=datetime(2026, 1, 1, tzinfo=timezone.utc),
        age_group="18-64",
        department="Emergency",
        triage_level=2,
        previous_status=None,
        current_status="ARRIVED",
        arrival_time_simulated=datetime(2026, 1, 1, tzinfo=timezone.utc),
        wait_time_minutes=None,
    )
    failed_client = _FakeKafkaProducer(delivery_error="broker rejected message")
    publisher = KafkaPublisher(failed_client, "test-topic")

    with pytest.raises(KafkaDeliveryError, match="broker rejected message"):
        publisher.publish(transition, datetime.now(timezone.utc))

    message = failed_client.messages[0]
    assert message["topic"] == "test-topic"
    assert message["key"] == "patient-1"
    assert json.loads(message["value"])["patient_id"] == "patient-1"


def test_producer_run_uses_fake_clock_and_flushes_deliveries() -> None:
    class FakeClock:
        value = 0.0

        def monotonic(self) -> float:
            return self.value

        def sleep(self, seconds: float) -> None:
            self.value += seconds

    clock = FakeClock()
    client = _FakeKafkaProducer()
    summary = run_producer(
        ProducerSettings(duration_seconds=60, seed=1),
        producer_client=client,
        monotonic=clock.monotonic,
        sleep=clock.sleep,
        utc_now=lambda: datetime(2026, 1, 1, tzinfo=timezone.utc),
    )

    assert summary.elapsed_real_seconds == 60
    assert summary.events_generated > 0
    assert summary.events_delivered == summary.events_generated
    assert len(client.messages) == summary.events_generated
