from __future__ import annotations

import logging
import signal
import threading
from typing import Any

from confluent_kafka import Consumer

from hospitalflow.events import parse_event_payload
from hospitalflow.storage import (
    StorageSettings,
    connect_database,
    persist_raw_event,
)


LOGGER = logging.getLogger("hospitalflow.consumer")
POLL_TIMEOUT_SECONDS = 1.0


def kafka_consumer_config(settings: StorageSettings) -> dict[str, object]:
    return {
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": "hospitalflow-storage",
        "group.id": settings.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    }


def process_message(message: Any, consumer: Any, connection: Any) -> bool:
    if message.error() is not None:
        raise RuntimeError(f"Kafka message error: {message.error()}")

    event = parse_event_payload(message.value())
    inserted = persist_raw_event(connection, event)
    committed = consumer.commit(message=message, asynchronous=False)
    if committed is not None:
        for partition in committed:
            if partition.error is not None:
                raise RuntimeError(f"Kafka offset commit failed: {partition.error}")

    LOGGER.info(
        "Committed event_id=%s inserted=%s topic=%s partition=%s offset=%s",
        event.transition.event_id,
        inserted,
        message.topic(),
        message.partition(),
        message.offset(),
    )
    return inserted


def run_storage_consumer(
    settings: StorageSettings,
    stop_event: threading.Event | None = None,
) -> None:
    stop = stop_event or threading.Event()
    consumer = Consumer(kafka_consumer_config(settings))
    connection = None
    try:
        connection = connect_database(settings)
        consumer.subscribe([settings.topic])
        LOGGER.info(
            "Consuming topic=%s group_id=%s",
            settings.topic,
            settings.group_id,
        )
        while not stop.is_set():
            message = consumer.poll(POLL_TIMEOUT_SECONDS)
            if message is not None:
                process_message(message, consumer, connection)
    finally:
        try:
            consumer.close()
        finally:
            if connection is not None:
                connection.close()


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = StorageSettings.from_env()
    stop_event = threading.Event()
    previous_handlers: dict[int, Any] = {}

    def request_shutdown(signum: int, _frame: Any) -> None:
        del _frame
        LOGGER.info("Received signal %s; stopping storage consumer", signum)
        stop_event.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        previous_handlers[signum] = signal.signal(signum, request_shutdown)
    try:
        run_storage_consumer(settings, stop_event)
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
