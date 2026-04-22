"""
DuckDB client for analytics (postgres_scanner over core.bet_logs).
"""

import duckdb
from urllib.parse import parse_qsl, unquote, urlparse

from src.core.config import settings


def get_postgres_url() -> str:
    """
    Return libpq-style PostgreSQL connection string
    for DuckDB postgres_scanner.

    DuckDB's `postgres_scan` expects key=value connection info,
    not SQLAlchemy URLs.
    """
    parsed = urlparse(settings.sync_database_url)
    if parsed.scheme not in {"postgresql", "postgres"} and not parsed.scheme.startswith(
        "postgresql+"
    ):
        raise ValueError(
            "Unsupported PostgreSQL URL scheme for DuckDB postgres_scanner"
        )

    parts: list[str] = []
    if parsed.hostname:
        parts.append(f"host={unquote(parsed.hostname)}")
    if parsed.port:
        parts.append(f"port={parsed.port}")
    if parsed.path and parsed.path != "/":
        parts.append(f"dbname={unquote(parsed.path.lstrip('/'))}")
    if parsed.username:
        parts.append(f"user={unquote(parsed.username)}")
    if parsed.password:
        parts.append(f"password={unquote(parsed.password)}")

    for key, value in parse_qsl(parsed.query, keep_blank_values=True):
        parts.append(f"{key}={value}")

    return " ".join(parts)


def get_duckdb_postgres_connection():
    """
    Return DuckDB connection with postgres_scanner loaded.
    Caller must close the connection.
    """
    conn = duckdb.connect(":memory:")
    conn.execute(f"SET threads TO {settings.duckdb_threads}")
    conn.execute(f"SET memory_limit='{settings.duckdb_memory_limit}'")
    conn.execute("INSTALL postgres_scanner")
    conn.execute("LOAD postgres_scanner")
    return conn
