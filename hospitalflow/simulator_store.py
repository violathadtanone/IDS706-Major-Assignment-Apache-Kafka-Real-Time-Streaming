from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True, slots=True)
class PendingEvent:
    event_id: str
    patient_id: str
    payload: str


class SimulatorOutbox:
    def __init__(self, path: str) -> None:
        database_path = Path(path)
        database_path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(database_path, timeout=30)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._connection.execute("PRAGMA synchronous = FULL")
        self._connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS simulator_checkpoint (
                checkpoint_id INTEGER PRIMARY KEY CHECK (checkpoint_id = 1),
                payload TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS simulator_outbox (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL UNIQUE,
                patient_id TEXT NOT NULL,
                payload TEXT NOT NULL
            );
            """
        )
        self._connection.commit()

    def load_checkpoint(self) -> dict[str, Any] | None:
        row = self._connection.execute(
            "SELECT payload FROM simulator_checkpoint WHERE checkpoint_id = 1"
        ).fetchone()
        return json.loads(row["payload"]) if row is not None else None

    def save_checkpoint_and_events(
        self,
        checkpoint: dict[str, Any],
        events: list[PendingEvent] | None = None,
    ) -> None:
        encoded_checkpoint = json.dumps(
            checkpoint, allow_nan=False, separators=(",", ":")
        )
        with self._connection:
            self._connection.execute(
                """
                INSERT INTO simulator_checkpoint (checkpoint_id, payload)
                VALUES (1, ?)
                ON CONFLICT (checkpoint_id) DO UPDATE SET payload = excluded.payload
                """,
                (encoded_checkpoint,),
            )
            for event in events or []:
                existing = self._connection.execute(
                    """
                    SELECT patient_id, payload
                    FROM simulator_outbox
                    WHERE event_id = ?
                    """,
                    (event.event_id,),
                ).fetchone()
                if existing is not None:
                    if (
                        existing["patient_id"] != event.patient_id
                        or existing["payload"] != event.payload
                    ):
                        raise ValueError(
                            f"Outbox event {event.event_id} conflicts with its "
                            "persisted payload"
                        )
                    continue
                self._connection.execute(
                    """
                    INSERT INTO simulator_outbox (event_id, patient_id, payload)
                    VALUES (?, ?, ?)
                    """,
                    (event.event_id, event.patient_id, event.payload),
                )

    def pending_events(self) -> list[PendingEvent]:
        rows = self._connection.execute(
            """
            SELECT event_id, patient_id, payload
            FROM simulator_outbox
            ORDER BY sequence
            """
        ).fetchall()
        return [
            PendingEvent(
                event_id=row["event_id"],
                patient_id=row["patient_id"],
                payload=row["payload"],
            )
            for row in rows
        ]

    def acknowledge(self, event_ids: list[str]) -> None:
        if not event_ids:
            return
        with self._connection:
            self._connection.executemany(
                "DELETE FROM simulator_outbox WHERE event_id = ?",
                [(event_id,) for event_id in event_ids],
            )

    def close(self) -> None:
        self._connection.close()
