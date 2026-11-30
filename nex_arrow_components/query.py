from __future__ import annotations

from contextlib import contextmanager
import fcntl
import hashlib
import os
from pathlib import Path
import tempfile


@contextmanager
def _sidecar_lock(key: str):
    digest = hashlib.sha256(key.encode()).hexdigest()
    path = Path(tempfile.gettempdir()) / ("nex_arrow_" + digest + ".lock")
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(descriptor)
        try:
            path.unlink()
        except FileNotFoundError:
            pass


def query_arrow(sql: str, tables: dict[str, object]):
    """Execute vectorized DuckDB 2.0 ANSI-SQL query directly against shared memory Arrow tables."""
    try:
        import duckdb
    except ImportError as exc:
        raise RuntimeError("DuckDB is required for SQL analytics") from exc
    key = sql + "|" + "|".join(sorted(tables))
    with _sidecar_lock(key):
        connection = duckdb.connect(database=":memory:")
        try:
            for name, table in tables.items():
                if not name.isidentifier():
                    raise ValueError("table names must be identifiers")
                connection.register(name, table)
            # DuckDB 2.0 Relation API Parity: .sql(sql).to_arrow_table() replaces removed fetch_arrow_table()
            return connection.sql(sql).to_arrow_table()
        finally:
            connection.close()
