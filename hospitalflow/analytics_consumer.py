from __future__ import annotations

import logging
import signal
import threading
import time
from datetime import datetime
from typing import Any

from confluent_kafka import Consumer

from hospitalflow.analytics import AnalyticsConfig, persist_analytics_event
from hospitalflow.events import parse_event_payload
from hospitalflow.forecasting import (
    ForecastSettings,
    process_pending_forecasts,
)
from hospitalflow.retention import RetentionSettings, purge_expired_records
from hospitalflow.storage import StorageSettings, connect_database


LOGGER = logging.getLogger("hospitalflow.analytics")
POLL_TIMEOUT_SECONDS = 1.0
FORECAST_RETRY_SECONDS = 1.0
FORECAST_BATCH_SIZE = 100


def kafka_consumer_config(settings: StorageSettings) -> dict[str, object]:
    return {
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": "hospitalflow-analytics",
        "group.id": settings.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    }


def _commit_offset(consumer: Any, message: Any) -> None:
    committed = consumer.commit(message=message, asynchronous=False)
    if committed is not None:
        for partition in committed:
            if partition.error is not None:
                raise RuntimeError(f"Kafka offset commit failed: {partition.error}")


def process_message(
    message: Any,
    consumer: Any,
    connection: Any,
    config: AnalyticsConfig,
    calculated_at_utc: datetime | None = None,
) -> int | None:
    if message.error() is not None:
        raise RuntimeError(f"Kafka message error: {message.error()}")
    event = parse_event_payload(message.value())
    snapshot_id = persist_analytics_event(
        connection,
        event,
        config,
        calculated_at_utc=calculated_at_utc,
    )
    _commit_offset(consumer, message)
    if snapshot_id is not None:
        LOGGER.info(
            "Committed event_id=%s snapshot_id=%s topic=%s partition=%s offset=%s",
            event.transition.event_id,
            snapshot_id,
            message.topic(),
            message.partition(),
            message.offset(),
        )
    else:
        LOGGER.info(
            "Committed duplicate event_id=%s topic=%s partition=%s offset=%s",
            event.transition.event_id,
            message.topic(),
            message.partition(),
            message.offset(),
        )
    return snapshot_id


def _process_forecasts(
    storage_settings: StorageSettings, forecast_settings: ForecastSettings
) -> int:
    connection = connect_database(storage_settings)
    try:
        return process_pending_forecasts(
            connection,
            forecast_settings,
            limit=FORECAST_BATCH_SIZE,
        )
    finally:
        connection.close()


def _attempt_forecasts(
    storage_settings: StorageSettings, forecast_settings: ForecastSettings
) -> int | None:
    started = time.monotonic()
    try:
        processed = _process_forecasts(storage_settings, forecast_settings)
        duration = time.monotonic() - started
        if processed or duration >= 1.0:
            LOGGER.info(
                "Forecast batch completed: snapshots=%d duration_seconds=%.3f",
                processed,
                duration,
            )
        return processed
    except Exception:
        LOGGER.exception(
            "Optional forecasting failed; mandatory analytics continues"
        )
        return None


def _forecast_worker(
    stop: threading.Event,
    storage_settings: StorageSettings,
    forecast_settings: ForecastSettings,
) -> None:
    while not stop.is_set():
        _attempt_forecasts(storage_settings, forecast_settings)
        stop.wait(FORECAST_RETRY_SECONDS)


def run_analytics_consumer(
    settings: StorageSettings,
    analytics_config: AnalyticsConfig,
    forecast_settings: ForecastSettings,
    stop_event: threading.Event | None = None,
    retention_settings: RetentionSettings | None = None,
) -> None:
    stop = stop_event or threading.Event()
    retention = retention_settings or RetentionSettings.from_env()
    consumer = Consumer(kafka_consumer_config(settings))
    connection = None
    forecast_thread = threading.Thread(
        target=_forecast_worker,
        args=(stop, settings, forecast_settings),
        name="hospitalflow-forecast-worker",
        daemon=True,
    )
    next_retention_attempt = time.monotonic() + retention.interval_seconds
    try:
        connection = connect_database(settings)
        consumer.subscribe([settings.topic])
        LOGGER.info(
            "Consuming topic=%s group_id=%s",
            settings.topic,
            settings.group_id,
        )
        forecast_thread.start()
        while not stop.is_set():
            message = consumer.poll(POLL_TIMEOUT_SECONDS)
            if message is not None:
                process_message(message, consumer, connection, analytics_config)

            if time.monotonic() >= next_retention_attempt:
                deleted = purge_expired_records(connection, retention)
                LOGGER.info("Applied bounded database retention: %s", deleted)
                next_retention_attempt = time.monotonic() + retention.interval_seconds
    finally:
        stop.set()
        if forecast_thread.is_alive():
            forecast_thread.join(timeout=30)
            if forecast_thread.is_alive():
                LOGGER.error("Forecast worker did not stop within 30 seconds")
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
    storage_settings = StorageSettings.from_env(
        group_id_default="hospital-analytics"
    )
    analytics_config = AnalyticsConfig.from_env()
    forecast_settings = ForecastSettings.from_env()
    stop_event = threading.Event()
    previous_handlers: dict[int, Any] = {}

    def request_shutdown(signum: int, _frame: Any) -> None:
        del _frame
        LOGGER.info("Received signal %s; stopping analytics consumer", signum)
        stop_event.set()

    for signum in (signal.SIGINT, signal.SIGTERM):
        previous_handlers[signum] = signal.signal(signum, request_shutdown)
    try:
        run_analytics_consumer(
            storage_settings,
            analytics_config,
            forecast_settings,
            stop_event,
        )
    finally:
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
