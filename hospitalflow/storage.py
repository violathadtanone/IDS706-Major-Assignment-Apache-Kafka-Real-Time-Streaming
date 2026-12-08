from __future__ import annotations

import json
import os
from dataclasses import dataclass

import psycopg

from hospitalflow.events import EVENT_TYPE, ValidatedPatientEvent


@dataclass(frozen=True, slots=True)
class StorageSettings:
    bootstrap_servers: str
    topic: str
    group_id: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str

    @classmethod
    def from_env(cls, group_id_default: str = "hospital-storage") -> StorageSettings:
        password = os.getenv("POSTGRES_PASSWORD")
        if not password:
            raise ValueError("POSTGRES_PASSWORD must be set")
        return cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic=os.getenv("KAFKA_TOPIC", "hospital-patient-events"),
            group_id=os.getenv("KAFKA_GROUP_ID", group_id_default),
            postgres_host=os.getenv("POSTGRES_HOST", "postgres"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            postgres_db=os.getenv("POSTGRES_DB", "hospitalflow"),
            postgres_user=os.getenv("POSTGRES_USER", "hospitalflow"),
            postgres_password=password,
        )


def connect_database(settings: StorageSettings) -> psycopg.Connection:
    return psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    )


def persist_raw_event(
    connection: psycopg.Connection, event: ValidatedPatientEvent
) -> bool:
    transition = event.transition
    with connection.transaction():
        result = connection.execute(
            """
            INSERT INTO raw_events (
                event_id,
                patient_id,
                emitted_at_utc,
                simulated_at,
                event_type,
                age_group,
                department,
                triage_level,
                previous_status,
                current_status,
                arrival_time_simulated,
                wait_time_minutes,
                payload
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb
            )
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                transition.event_id,
                transition.patient_id,
                event.emitted_at_utc,
                transition.simulated_at,
                EVENT_TYPE,
                transition.age_group,
                transition.department,
                transition.triage_level,
                transition.previous_status,
                transition.current_status,
                transition.arrival_time_simulated,
                transition.wait_time_minutes,
                json.dumps(event.payload, allow_nan=False),
            ),
        )
        inserted = result.fetchone() is not None
    return inserted
