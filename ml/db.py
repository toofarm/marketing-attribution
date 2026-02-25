"""
DB connection helper for ML scripts.
Uses connection URI (from env or Airflow PostgresHook) to get a psycopg2 connection.
"""

import os
from typing import Optional

import psycopg2  # type: ignore[import-untyped]


def get_connection(
    conn_uri: Optional[str] = None, conn_id: Optional[str] = "marketing_postgres"
) -> "psycopg2.extensions.connection":
    """
    Return a psycopg2 connection. Use conn_uri if provided; else try Airflow conn_id; else env MARKETING_POSTGRES_URI.
    """
    if conn_uri is None and conn_id:
        try:
            from airflow.providers.postgres.hooks.postgres import PostgresHook  # type: ignore[import-untyped]

            conn_uri = PostgresHook(conn_id=conn_id).get_uri()
        except Exception:
            conn_uri = os.environ.get("MARKETING_POSTGRES_URI")
    if not conn_uri:
        raise ValueError(
            "Need conn_uri or conn_id (with Airflow) or env MARKETING_POSTGRES_URI"
        )
    return _connect_from_uri(conn_uri)


def _connect_from_uri(uri: str) -> "psycopg2.extensions.connection":
    """Parse postgresql:// or postgres:// URI and return psycopg2 connection."""
    from urllib.parse import urlparse, unquote_plus

    u = urlparse(uri)
    if u.scheme not in ("postgres", "postgresql"):
        raise ValueError("Expected postgresql or postgres URI")
    host = u.hostname or "localhost"
    port = u.port or 5432
    user = unquote_plus(u.username) if u.username else None
    password = unquote_plus(u.password) if u.password else None
    dbname = (u.path or "").strip("/") or "postgres"
    return psycopg2.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=dbname,
    )
