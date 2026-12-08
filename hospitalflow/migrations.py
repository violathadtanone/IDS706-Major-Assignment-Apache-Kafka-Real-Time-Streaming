from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from hospitalflow.storage import StorageSettings, connect_database


LOGGER = logging.getLogger("hospitalflow.migrations")
MIGRATIONS_DIR = Path(__file__).resolve().parents[1] / "db" / "migrations"


def apply_migrations(
    connection: Any, migrations_dir: Path = MIGRATIONS_DIR
) -> list[str]:
    if not migrations_dir.is_dir():
        raise FileNotFoundError(
            f"Database migrations directory not found: {migrations_dir}"
        )
    migration_files = sorted(migrations_dir.glob("*.sql"))
    if not migration_files:
        raise RuntimeError(f"No SQL database migrations found in {migrations_dir}")

    with connection.transaction():
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version TEXT PRIMARY KEY,
                applied_at_utc TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )

    applied: list[str] = []
    for path in migration_files:
        version = path.stem
        with connection.transaction():
            exists = connection.execute(
                "SELECT 1 FROM schema_migrations WHERE version = %s",
                (version,),
            ).fetchone()
            if exists is None:
                statements = [
                    statement.strip()
                    for statement in path.read_text(encoding="utf-8").split(";")
                    if statement.strip()
                ]
                for statement in statements:
                    connection.execute(statement, prepare=False)
                connection.execute(
                    "INSERT INTO schema_migrations (version) VALUES (%s)",
                    (version,),
                )
        if exists is not None:
            continue
        applied.append(version)
        LOGGER.info("Applied database migration %s", version)
    return applied


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = StorageSettings.from_env()
    connection = connect_database(settings)
    connection.autocommit = True
    try:
        applied = apply_migrations(connection)
        if not applied:
            LOGGER.info("Database schema is up to date")
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
