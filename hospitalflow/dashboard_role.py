from __future__ import annotations

import logging
import os

import psycopg
from psycopg import sql

from hospitalflow.storage import StorageSettings, connect_database


LOGGER = logging.getLogger("hospitalflow.dashboard_role")
DASHBOARD_TABLES = (
    "analytics_state",
    "forecast_observations",
    "metrics_snapshots",
    "raw_events",
    "wait_forecasts",
)


def provision_dashboard_role(
    connection: psycopg.Connection,
    settings: StorageSettings,
    role_name: str,
    password: str,
) -> None:
    if not role_name or "\x00" in role_name or len(role_name.encode("utf-8")) > 63:
        raise ValueError("DASHBOARD_DB_USER must be a valid PostgreSQL role name")
    if role_name == settings.postgres_user:
        raise ValueError("Dashboard database role must differ from POSTGRES_USER")
    if not password or "\x00" in password:
        raise ValueError("DASHBOARD_DB_PASSWORD must be set")

    role_identifier = sql.Identifier(role_name)
    with connection.transaction():
        existing_role = connection.execute(
            """
            SELECT oid, rolsuper, rolcreatedb, rolcreaterole, rolreplication,
                   rolbypassrls
            FROM pg_roles
            WHERE rolname = %s
            """,
            (role_name,),
        ).fetchone()
        if existing_role is not None:
            role_oid = existing_role[0]
            owns_public_objects = connection.execute(
                """
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_class
                    WHERE relowner = %s
                      AND relnamespace = 'public'::regnamespace
                )
                """,
                (role_oid,),
            ).fetchone()[0]
            if owns_public_objects:
                raise RuntimeError(
                    "Dashboard database role owns public objects; refusing to alter it"
                )
            memberships = connection.execute(
                """
                SELECT parent.rolname
                FROM pg_auth_members AS membership
                JOIN pg_roles AS parent ON parent.oid = membership.roleid
                WHERE membership.member = %s
                """,
                (role_oid,),
            ).fetchall()
            for (parent_role,) in memberships:
                connection.execute(
                    sql.SQL("REVOKE {} FROM {}").format(
                        sql.Identifier(parent_role),
                        role_identifier,
                    )
                )
            connection.execute(
                sql.SQL(
                    "ALTER ROLE {} WITH LOGIN PASSWORD {} NOSUPERUSER "
                    "NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS"
                ).format(role_identifier, sql.Literal(password))
            )
        else:
            connection.execute(
                sql.SQL(
                    "CREATE ROLE {} WITH LOGIN PASSWORD {} NOSUPERUSER "
                    "NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS"
                ).format(role_identifier, sql.Literal(password))
            )

        connection.execute(
            sql.SQL("ALTER ROLE {} SET default_transaction_read_only TO on").format(
                role_identifier
            )
        )
        connection.execute(
            sql.SQL("ALTER ROLE {} SET statement_timeout TO '10s'").format(
                role_identifier
            )
        )
        connection.execute(
            sql.SQL(
                "REVOKE ALL PRIVILEGES ON DATABASE {} FROM {}"
            ).format(sql.Identifier(settings.postgres_db), role_identifier)
        )
        connection.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                sql.Identifier(settings.postgres_db), role_identifier
            )
        )
        connection.execute(
            sql.SQL("REVOKE ALL PRIVILEGES ON SCHEMA public FROM {}").format(
                role_identifier
            )
        )
        connection.execute(
            sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role_identifier)
        )
        connection.execute(
            sql.SQL("REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {}").format(
                role_identifier
            )
        )
        connection.execute(
            sql.SQL(
                "REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public FROM {}"
            ).format(role_identifier)
        )
        for table_name in DASHBOARD_TABLES:
            table = connection.execute(
                "SELECT to_regclass(%s)", (f"public.{table_name}",)
            ).fetchone()[0]
            if table is None:
                raise RuntimeError(
                    f"Required dashboard table is missing: public.{table_name}"
                )
            connection.execute(
                sql.SQL("GRANT SELECT ON TABLE {}.{} TO {}").format(
                    sql.Identifier("public"),
                    sql.Identifier(table_name),
                    role_identifier,
                )
            )

    LOGGER.info("Provisioned read-only dashboard database role %s", role_name)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = StorageSettings.from_env()
    role_name = os.getenv("DASHBOARD_DB_USER")
    password = os.getenv("DASHBOARD_DB_PASSWORD")
    if not role_name or not password:
        raise ValueError("DASHBOARD_DB_USER and DASHBOARD_DB_PASSWORD must be set")
    connection = connect_database(settings)
    try:
        provision_dashboard_role(connection, settings, role_name, password)
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
