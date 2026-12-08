from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from confluent_kafka import Producer

from hospitalflow.events import event_json
from hospitalflow.simulator import PatientSimulator, SCENARIOS


LOGGER = logging.getLogger("hospitalflow.producer")
TICK_SECONDS = 0.1
FLUSH_TIMEOUT_SECONDS = 30.0


class KafkaDeliveryError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ProducerSettings:
    bootstrap_servers: str = "kafka:9092"
    topic: str = "hospital-patient-events"
    scenario: str = "normal"
    bed_capacity: int = 6
    simulation_minutes_per_real_second: float = 1.0
    duration_seconds: float | None = None
    seed: int | None = None

    def __post_init__(self) -> None:
        if not self.bootstrap_servers:
            raise ValueError("bootstrap_servers must be non-empty")
        if not self.topic:
            raise ValueError("topic must be non-empty")
        if self.scenario not in SCENARIOS:
            raise ValueError(f"Unknown scenario: {self.scenario}")
        if self.bed_capacity < 1:
            raise ValueError("bed_capacity must be at least one")
        if self.simulation_minutes_per_real_second <= 0:
            raise ValueError("simulation speed must be positive")
        if self.duration_seconds is not None and self.duration_seconds <= 0:
            raise ValueError("duration_seconds must be positive")


class KafkaPublisher:
    def __init__(self, client: Any, topic: str) -> None:
        self._client = client
        self._topic = topic
        self._errors: list[str] = []
        self.delivered_count = 0

    def _on_delivery(self, error: Any, _message: Any) -> None:
        del _message
        if error is not None:
            message = str(error)
            self._errors.append(message)
            LOGGER.error("Kafka delivery failed: %s", message)
        else:
            self.delivered_count += 1

    def _raise_if_failed(self) -> None:
        if self._errors:
            failures = "; ".join(self._errors)
            self._errors.clear()
            raise KafkaDeliveryError(f"Kafka delivery failed: {failures}")

    def publish(self, transition: Any, emitted_at_utc: datetime) -> None:
        value = event_json(transition, emitted_at_utc)
        while True:
            try:
                self._client.produce(
                    self._topic,
                    key=transition.patient_id,
                    value=value,
                    on_delivery=self._on_delivery,
                )
                break
            except BufferError:
                self._client.poll(0.5)
                self._raise_if_failed()
        self._client.poll(0)
        self._raise_if_failed()

    def flush(self) -> None:
        remaining = self._client.flush(FLUSH_TIMEOUT_SECONDS)
        self._raise_if_failed()
        if remaining:
            raise KafkaDeliveryError(
                f"Kafka flush timed out with {remaining} message(s) undelivered"
            )


@dataclass(frozen=True, slots=True)
class RunSummary:
    elapsed_real_seconds: float
    events_generated: int
    events_delivered: int
    unique_patients: int
    completed_journeys: int
    status_event_counts: dict[str, int]
    max_beds_occupied: int


def run_producer(
    settings: ProducerSettings,
    stop_event: threading.Event | None = None,
    producer_client: Any | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    utc_now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> RunSummary:
    stop = stop_event or threading.Event()
    client = producer_client
    if client is None:
        client = Producer(
            {
                "bootstrap.servers": settings.bootstrap_servers,
                "client.id": "hospitalflow-producer",
                "acks": "all",
                "enable.idempotence": True,
                "retries": 5,
                "max.in.flight.requests.per.connection": 5,
                "message.timeout.ms": 15000,
            }
        )

    publisher = KafkaPublisher(client, settings.topic)
    started_at = monotonic()
    simulation_start = utc_now()
    simulator = PatientSimulator(
        scenario=settings.scenario,
        bed_capacity=settings.bed_capacity,
        seed=settings.seed,
        start_time=simulation_start,
    )
    events_generated = 0

    try:
        while not stop.is_set():
            elapsed = monotonic() - started_at
            if (
                settings.duration_seconds is not None
                and elapsed >= settings.duration_seconds
            ):
                break
            simulated_now = simulation_start + timedelta(
                minutes=elapsed * settings.simulation_minutes_per_real_second
            )
            for transition in simulator.advance_to(simulated_now):
                publisher.publish(transition, utc_now())
                events_generated += 1
            client.poll(0)
            pause = TICK_SECONDS
            if settings.duration_seconds is not None:
                remaining = settings.duration_seconds - (monotonic() - started_at)
                pause = min(pause, max(0.0, remaining))
            if pause:
                sleep(pause)
    finally:
        publisher.flush()

    elapsed = monotonic() - started_at
    return RunSummary(
        elapsed_real_seconds=elapsed,
        events_generated=events_generated,
        events_delivered=publisher.delivered_count,
        unique_patients=simulator.patients_started,
        completed_journeys=simulator.completed_journeys,
        status_event_counts=dict(simulator.event_counts),
        max_beds_occupied=simulator.max_beds_occupied,
    )


def _parse_args(argv: list[str] | None = None) -> ProducerSettings:
    parser = argparse.ArgumentParser(description="Publish synthetic HospitalFlow events")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "hospital-patient-events"),
    )
    parser.add_argument(
        "--scenario",
        choices=sorted(SCENARIOS),
        default=os.getenv("HOSPITALFLOW_SCENARIO", "normal"),
    )
    parser.add_argument(
        "--bed-capacity",
        type=int,
        default=int(os.getenv("HOSPITALFLOW_BED_CAPACITY", "6")),
    )
    parser.add_argument(
        "--simulation-minutes-per-real-second",
        type=float,
        default=float(os.getenv("HOSPITALFLOW_SIMULATION_SPEED", "1")),
    )
    parser.add_argument(
        "--duration-seconds",
        type=float,
        default=None,
        help="Stop after this many real seconds; run indefinitely if omitted",
    )
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args(argv)
    return ProducerSettings(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        scenario=args.scenario,
        bed_capacity=args.bed_capacity,
        simulation_minutes_per_real_second=args.simulation_minutes_per_real_second,
        duration_seconds=args.duration_seconds,
        seed=args.seed,
    )


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = _parse_args(argv)
    stop_event = threading.Event()
    previous_handlers: dict[int, Any] = {}

    def request_shutdown(signum: int, _frame: Any) -> None:
        del _frame
        LOGGER.info("Received signal %s; stopping after queued events are delivered", signum)
        stop_event.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        previous_handlers[signum] = signal.signal(signum, request_shutdown)
    try:
        summary = run_producer(settings, stop_event=stop_event)
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)

    LOGGER.info(
        "Stopped: elapsed=%.1fs generated=%d delivered=%d patients=%d completed=%d "
        "max_beds=%d status_events=%s",
        summary.elapsed_real_seconds,
        summary.events_generated,
        summary.events_delivered,
        summary.unique_patients,
        summary.completed_journeys,
        summary.max_beds_occupied,
        json.dumps(summary.status_event_counts, sort_keys=True),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
