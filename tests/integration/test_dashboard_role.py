from __future__ import annotations

import os
from dataclasses import replace

import psycopg
import pytest

from hospitalflow.dashboard_role import DASHBOARD_TABLES, provision_dashboard_role
from hospitalflow.storage import StorageSettings, connect_database


def test_dashboard_role_is_read_only_and_limited_to_dashboard_tables() -> None:
    settings = StorageSettings.from_env()
    role_name = os.environ["DASHBOARD_DB_USER"]
    role_password = os.environ["DASHBOARD_DB_PASSWORD"]
    admin_connection = connect_database(settings)
    try:
        provision_dashboard_role(
            admin_connection,
            settings,
            role_name,
            role_password,
        )
    finally:
        admin_connection.close()

    dashboard_settings = replace(
        settings,
        postgres_user=role_name,
        postgres_password=role_password,
    )
    dashboard_connection = connect_database(dashboard_settings)
    try:
        for table_name in DASHBOARD_TABLES:
            dashboard_connection.execute(
                psycopg.sql.SQL("SELECT count(*) FROM public.{}").format(
                    psycopg.sql.Identifier(table_name)
                )
            ).fetchone()

        privileges = dashboard_connection.execute(
            """
            SELECT has_table_privilege(current_user, 'public.raw_events', 'SELECT'),
                   has_table_privilege(current_user, 'public.raw_events', 'INSERT')
            """
        ).fetchone()
        assert privileges == (True, False)

        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            dashboard_connection.execute("INSERT INTO raw_events DEFAULT VALUES")
    finally:
        dashboard_connection.close()
