from __future__ import annotations

import os
import subprocess
import sys

from hospitalflow.storage import StorageSettings, connect_database


EXPECTED_MIGRATIONS = {
    "002_analytics_forecasting",
    "003_bounded_retention",
}


def _run_migration_runner() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "hospitalflow.migrations"],
        capture_output=True,
        check=False,
        env=os.environ.copy(),
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, (
        "Migration runner failed after process exit:\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )


def _assert_committed_migrations_are_visible() -> None:
    connection = connect_database(StorageSettings.from_env())
    try:
        versions = {
            row[0]
            for row in connection.execute(
                "SELECT version FROM schema_migrations WHERE version = ANY(%s)",
                (sorted(EXPECTED_MIGRATIONS),),
            ).fetchall()
        }
        retention_index = connection.execute(
            "SELECT to_regclass('public.processed_events_retention_idx')"
        ).fetchone()[0]
    finally:
        connection.close()

    assert versions == EXPECTED_MIGRATIONS
    assert retention_index == "processed_events_retention_idx"


def test_migration_runner_commits_durably_and_reruns_idempotently() -> None:
    _run_migration_runner()
    _assert_committed_migrations_are_visible()

    _run_migration_runner()
    _assert_committed_migrations_are_visible()
