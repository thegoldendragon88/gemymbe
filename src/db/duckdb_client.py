"""
DuckDB client for analytics (postgres_scanner over core.bet_logs).
"""

import duckdb

from src.core.config import settings


def get_postgres_url() -> str:
    """Synchronous PostgreSQL URL for DuckDB postgres extension."""
    return settings.sync_database_url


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
