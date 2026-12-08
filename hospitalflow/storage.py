from __future__ import annotations

import json
import os
import tempfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import psycopg

from hospitalflow.events import EVENT_TYPE, ValidatedPatientEvent
from hospitalflow.simulator import RecoveredPatient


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
    postgres_sslmode: str | None = None
    postgres_sslrootcert: str | None = None

    @classmethod
    def from_env(cls, group_id_default: str = "hospital-storage") -> StorageSettings:
        password = os.getenv("POSTGRES_PASSWORD")
        if not password:
            raise ValueError("POSTGRES_PASSWORD must be set")
        settings = cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic=os.getenv("KAFKA_TOPIC", "hospital-patient-events"),
            group_id=os.getenv("KAFKA_GROUP_ID", group_id_default),
            postgres_host=os.getenv("POSTGRES_HOST", "postgres"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            postgres_db=os.getenv("POSTGRES_DB", "hospitalflow"),
            postgres_user=os.getenv("POSTGRES_USER", "hospitalflow"),
            postgres_password=password,
            postgres_sslmode=os.getenv("POSTGRES_SSLMODE") or None,
            postgres_sslrootcert=os.getenv("POSTGRES_SSLROOTCERT") or None,
        )
        _validate_ssl_settings(settings)
        return settings


_VERIFIED_SSL_MODES = {"verify-ca", "verify-full"}
_ALLOWED_SSL_MODES = {
    "disable",
    "allow",
    "prefer",
    "require",
    *_VERIFIED_SSL_MODES,
}


def _validate_ssl_settings(settings: StorageSettings) -> None:
    mode = settings.postgres_sslmode
    root_certificate = settings.postgres_sslrootcert
    if mode is not None and mode not in _ALLOWED_SSL_MODES:
        raise ValueError(
            "POSTGRES_SSLMODE must be one of: "
            + ", ".join(sorted(_ALLOWED_SSL_MODES))
        )
    if mode in _VERIFIED_SSL_MODES and not root_certificate:
        raise ValueError(
            "POSTGRES_SSLROOTCERT is required when POSTGRES_SSLMODE verifies certificates"
        )
    if root_certificate and mode not in _VERIFIED_SSL_MODES:
        raise ValueError(
            "POSTGRES_SSLROOTCERT requires POSTGRES_SSLMODE=verify-ca or verify-full"
        )


def connect_database(settings: StorageSettings) -> psycopg.Connection:
    _validate_ssl_settings(settings)
    parameters: dict[str, object] = {
        "host": settings.postgres_host,
        "port": settings.postgres_port,
        "dbname": settings.postgres_db,
        "user": settings.postgres_user,
        "password": settings.postgres_password,
    }
    if settings.postgres_sslmode is not None:
        parameters["sslmode"] = settings.postgres_sslmode
    root_certificate = settings.postgres_sslrootcert
    if root_certificate and root_certificate.lstrip().startswith(
        "-----BEGIN CERTIFICATE-----"
    ):
        with tempfile.NamedTemporaryFile(mode="w", encoding="ascii") as cert_file:
            cert_file.write(root_certificate)
            cert_file.flush()
            parameters["sslrootcert"] = cert_file.name
            return psycopg.connect(**parameters)
    if root_certificate:
        cert_path = Path(root_certificate)
        if not cert_path.is_file():
            raise ValueError(
                "POSTGRES_SSLROOTCERT must be a readable certificate file or PEM certificate"
            )
        parameters["sslrootcert"] = str(cert_path)
    return psycopg.connect(**parameters)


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


def load_active_patient_states(
    connection: psycopg.Connection,
) -> tuple[datetime | None, list[RecoveredPatient]]:
    latest_simulated_at = connection.execute(
        "SELECT MAX(simulated_at) FROM raw_events"
    ).fetchone()[0]
    rows = connection.execute(
        """
        WITH latest_patient_events AS (
            SELECT DISTINCT ON (patient_id)
                patient_id,
                age_group,
                department,
                triage_level,
                arrival_time_simulated,
                simulated_at,
                current_status,
                wait_time_minutes
            FROM raw_events
            ORDER BY patient_id, emitted_at_utc DESC, event_id DESC
        )
        SELECT patient_id, age_group, department, triage_level,
               arrival_time_simulated, simulated_at, current_status,
               wait_time_minutes
        FROM latest_patient_events
        WHERE current_status = ANY(%s)
        ORDER BY arrival_time_simulated, patient_id
        """,
        (["ARRIVED", "TRIAGED", "WAITING", "IN_TREATMENT"],),
    ).fetchall()
    patients = [
        RecoveredPatient(
            patient_id=row[0],
            age_group=row[1],
            department=row[2],
            triage_level=row[3],
            arrival_time=row[4],
            simulated_at=row[5],
            status=row[6],
            wait_time_minutes=(
                float(row[7]) if row[7] is not None else None
            ),
        )
        for row in rows
    ]
    return latest_simulated_at, patients
