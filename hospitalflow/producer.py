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
from hospitalflow.simulator_store import PendingEvent, SimulatorOutbox
from hospitalflow.storage import (
    StorageSettings,
    connect_database,
    load_active_patient_states,
)


LOGGER = logging.getLogger("hospitalflow.producer")
TICK_SECONDS = 0.1
FLUSH_TIMEOUT_SECONDS = 30.0
CHECKPOINT_INTERVAL_SECONDS = 5.0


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
    checkpoint_path: str | None = None
    recover_active_state: bool = False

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
        if self.checkpoint_path == "":
            raise ValueError("checkpoint_path must be non-empty when set")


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
        self.publish_payload(
            transition.patient_id,
            event_json(transition, emitted_at_utc),
        )

    def publish_payload(self, patient_id: str, value: str) -> None:
        while True:
            try:
                self._client.produce(
                    self._topic,
                    key=patient_id,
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
    store = (
        SimulatorOutbox(settings.checkpoint_path)
        if settings.checkpoint_path is not None
        else None
    )
    checkpoint = store.load_checkpoint() if store is not None else None
    recovered_transitions = []
    if checkpoint is None:
        latest_simulated_at = None
        recovered_patients = []
        if store is not None and settings.recover_active_state:
            database_settings = StorageSettings.from_env()
            connection = connect_database(database_settings)
            try:
                latest_simulated_at, recovered_patients = load_active_patient_states(
                    connection
                )
            finally:
                connection.close()
        simulator = PatientSimulator(
            scenario=settings.scenario,
            bed_capacity=settings.bed_capacity,
            seed=settings.seed,
            start_time=latest_simulated_at or utc_now(),
        )
        if store is not None and settings.recover_active_state:
            recovered_transitions = simulator.adopt_active_patients(
                recovered_patients, simulator.simulated_time
            )
            simulator.mark_legacy_state_imported()
            LOGGER.info(
                "Imported %d active patient state(s) from raw event history",
                len(recovered_patients),
            )
        if store is not None:
            recovered_events = [
                PendingEvent(
                    event_id=transition.event_id,
                    patient_id=transition.patient_id,
                    payload=event_json(transition, utc_now()),
                )
                for transition in recovered_transitions
            ]
            store.save_checkpoint_and_events(
                simulator.to_checkpoint(), recovered_events
            )
    else:
        simulator = PatientSimulator.from_checkpoint(
            checkpoint,
            scenario=settings.scenario,
            bed_capacity=settings.bed_capacity,
        )
        if (
            store is not None
            and settings.recover_active_state
            and not simulator.legacy_state_imported
        ):
            database_settings = StorageSettings.from_env()
            connection = connect_database(database_settings)
            try:
                latest_simulated_at, recovered_patients = load_active_patient_states(
                    connection
                )
            finally:
                connection.close()
            recovery_time = max(
                simulator.simulated_time,
                latest_simulated_at or simulator.simulated_time,
            )
            recovered_transitions = simulator.adopt_active_patients(
                recovered_patients, recovery_time
            )
            simulator.mark_legacy_state_imported()
            LOGGER.info(
                "Imported %d active patient state(s) from raw event history",
                len(recovered_patients),
            )
            recovery_events = [
                PendingEvent(
                    event_id=transition.event_id,
                    patient_id=transition.patient_id,
                    payload=event_json(transition, utc_now()),
                )
                for transition in recovered_transitions
            ]
            store.save_checkpoint_and_events(
                simulator.to_checkpoint(), recovery_events
            )
    simulation_start = simulator.simulated_time
    events_generated = len(recovered_transitions)
    last_checkpoint_at = started_at

    def publish_pending() -> None:
        if store is None:
            return
        pending = store.pending_events()
        if not pending:
            return
        for event in pending:
            publisher.publish_payload(event.patient_id, event.payload)
        publisher.flush()
        store.acknowledge([event.event_id for event in pending])

    try:
        publish_pending()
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
            transitions = simulator.advance_to(simulated_now)
            if store is None:
                for transition in transitions:
                    publisher.publish(transition, utc_now())
                    events_generated += 1
            elif transitions:
                events = [
                    PendingEvent(
                        event_id=transition.event_id,
                        patient_id=transition.patient_id,
                        payload=event_json(transition, utc_now()),
                    )
                    for transition in transitions
                ]
                store.save_checkpoint_and_events(
                    simulator.to_checkpoint(), events
                )
                events_generated += len(events)
                publish_pending()
                last_checkpoint_at = monotonic()
            elif monotonic() - last_checkpoint_at >= CHECKPOINT_INTERVAL_SECONDS:
                store.save_checkpoint_and_events(simulator.to_checkpoint())
                last_checkpoint_at = monotonic()
            client.poll(0)
            pause = TICK_SECONDS
            if settings.duration_seconds is not None:
                remaining = settings.duration_seconds - (monotonic() - started_at)
                pause = min(pause, max(0.0, remaining))
            if pause:
                sleep(pause)
    finally:
        try:
            publisher.flush()
        finally:
            if store is not None:
                store.close()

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
    parser.add_argument(
        "--recover-active-state",
        action=argparse.BooleanOptionalAction,
        default=_boolean_env("HOSPITALFLOW_RECOVER_ACTIVE_STATE", True),
    )
    parser.add_argument(
        "--checkpoint-path",
        default=os.getenv("HOSPITALFLOW_SIMULATOR_STATE_PATH", "/data/simulator.sqlite"),
    )
    args = parser.parse_args(argv)
    return ProducerSettings(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        scenario=args.scenario,
        bed_capacity=args.bed_capacity,
        simulation_minutes_per_real_second=args.simulation_minutes_per_real_second,
        duration_seconds=args.duration_seconds,
        seed=args.seed,
        checkpoint_path=args.checkpoint_path,
        recover_active_state=args.recover_active_state,
    )


def _boolean_env(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be a boolean value")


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
