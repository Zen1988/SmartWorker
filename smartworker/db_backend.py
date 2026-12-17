"""Dual-backend database layer supporting SQLite (zero-setup local) and PostgreSQL (HA cluster).

Allows SmartWorker to run either:
  - Single-node / local CLI / air-gapped mode with SQLite (`smartworker.db`, `:memory:`)
  - Multi-replica High-Availability container mode backed by a PostgreSQL cluster
    (`postgresql://user:pass@pg1:5432,pg2:5432/smartworker?target_session_attrs=read-write`)

Features:
  - Automatic SQL dialect translation (`?` -> `%s`, `AUTOINCREMENT` -> `BIGSERIAL`, `PRAGMA` skip).
  - Per-tenant PostgreSQL schema isolation (`sw_<instance_id>` for state, `sw_auth` for RBAC/vault).
  - PostgreSQL session advisory locks (`pg_try_advisory_lock`) so multiple SmartWorker replicas
    can run concurrently behind a load balancer without duplicating polls, alerts, or apply jobs.
  - Safe DSN password redaction so credentials never leak to logs, UI, or `/healthz`.
"""

from __future__ import annotations

import hashlib
import re
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Sequence
from urllib.parse import urlsplit, urlunsplit


def is_postgres_dsn(target: str | Path | None) -> bool:
    """Return True if `target` is a PostgreSQL connection URL."""
    if not target:
        return False
    s = str(target).strip().lower()
    return s.startswith(("postgresql://", "postgres://", "postgresql+psycopg://", "postgresql+psycopg2://"))


def normalize_postgres_dsn(dsn: str) -> str:
    """Normalize `postgres://` or SQLAlchemy-style `postgresql+psycopg://` to standard `postgresql://`."""
    s = dsn.strip()
    for prefix in ("postgresql+psycopg://", "postgresql+psycopg2://", "postgres://"):
        if s.lower().startswith(prefix):
            return "postgresql://" + s[len(prefix):]
    return s


def redact_dsn(target: str | Path | None) -> str:
    """Mask password in PostgreSQL URLs before displaying in API/UI/logs; leave file paths unchanged."""
    if not target:
        return ""
    s = str(target)
    if not is_postgres_dsn(s):
        return s
    try:
        parts = urlsplit(normalize_postgres_dsn(s))
        netloc = parts.netloc
        if "@" in netloc:
            userinfo, hostpart = netloc.rsplit("@", 1)
            if ":" in userinfo:
                user, _pwd = userinfo.split(":", 1)
                netloc = f"{user}:***@{hostpart}"
        return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))
    except Exception:
        return "postgresql://***"


def sanitize_pg_schema(name: str, prefix: str = "sw_") -> str:
    """Convert an instance ID (e.g. 'nw-prod-1') into a safe lowercase PostgreSQL identifier."""
    cleaned = re.sub(r"[^a-zA-Z0-9_]", "_", (name or "default").strip().lower())
    cleaned = re.sub(r"_+", "_", cleaned).strip("_") or "default"
    if not cleaned.startswith(prefix):
        cleaned = f"{prefix}{cleaned}"
    return cleaned[:60]


def advisory_lock_key(lock_name: str) -> int:
    """Derive a deterministic signed 64-bit integer key for `pg_try_advisory_lock(bigint)`."""
    digest = hashlib.sha256(lock_name.encode("utf-8")).digest()[:8]
    return int.from_bytes(digest, byteorder="big", signed=True)


def translate_sqlite_ddl_to_postgres(ddl: str) -> list[str]:
    """Convert SmartWorker SQLite schema DDL into a list of PostgreSQL-compatible statements."""
    cleaned_lines: list[str] = []
    for raw_line in ddl.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("--"):
            continue
        if stripped.upper().startswith("PRAGMA "):
            continue
        # Strip inline SQL comments (`-- ...`) safely outside single quotes
        line = _strip_inline_comment(raw_line)
        line = re.sub(
            r"\bINTEGER\s+PRIMARY\s+KEY\s+AUTOINCREMENT\b",
            "BIGSERIAL PRIMARY KEY",
            line,
            flags=re.IGNORECASE,
        )
        cleaned_lines.append(line)

    joined = "\n".join(cleaned_lines)
    stmts: list[str] = []
    for part in joined.split(";"):
        stmt = part.strip()
        if stmt:
            stmts.append(stmt)
    return stmts


def _strip_inline_comment(line: str) -> str:
    in_quote = False
    i = 0
    n = len(line)
    while i < n:
        ch = line[i]
        if ch == "'":
            in_quote = not in_quote
        elif not in_quote and ch == "-" and i + 1 < n and line[i + 1] == "-":
            return line[:i].rstrip()
        i += 1
    return line


def translate_qmark_to_pyformat(sql: str) -> str:
    """Translate SQLite `?` placeholders (outside string literals) to PostgreSQL `%s` placeholders."""
    out: list[str] = []
    in_quote = False
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        if ch == "'":
            out.append(ch)
            if in_quote and i + 1 < n and sql[i + 1] == "'":
                out.append("'")
                i += 2
                continue
            in_quote = not in_quote
        elif not in_quote and ch == "?":
            out.append("%s")
        elif ch == "%":
            # Escape literal percent signs (e.g. LIKE '%foo%') for psycopg/psycopg2
            out.append("%%")
        else:
            out.append(ch)
        i += 1
    return "".join(out)


def _open_psycopg_connection(dsn: str, connect_timeout: int = 10) -> tuple[str, Any]:
    """Open a PostgreSQL connection using `psycopg` (v3, preferred) or `psycopg2` (fallback)."""
    norm = normalize_postgres_dsn(dsn)
    try:
        import psycopg
        from psycopg.rows import dict_row

        conn = psycopg.connect(norm, row_factory=dict_row, connect_timeout=connect_timeout)
        return "psycopg", conn
    except ImportError:
        pass

    try:
        import psycopg2
        from psycopg2.extras import RealDictCursor

        conn = psycopg2.connect(norm, cursor_factory=RealDictCursor, connect_timeout=connect_timeout)
        return "psycopg2", conn
    except ImportError as exc:
        raise RuntimeError(
            "PostgreSQL DSN configured, but neither `psycopg` nor `psycopg2` is installed. "
            "Install with: pip install 'psycopg[binary]>=3.2.0' (or `pip install -e '.[server]'`)."
        ) from exc


class DBConnection:
    """Uniform, thread-safe SQLite / PostgreSQL connection wrapper with dict-like row access."""

    def __init__(
        self,
        target: str | Path,
        pg_schema: str | None = None,
        check_same_thread: bool = True,
        connect_timeout: int = 10,
    ) -> None:
        self.raw_target = str(target)
        self.redacted_target = redact_dsn(self.raw_target)
        self.pg_schema = sanitize_pg_schema(pg_schema) if (pg_schema and is_postgres_dsn(self.raw_target)) else None
        self.connect_timeout = connect_timeout
        self.driver: str = "sqlite3"
        self.backend: str = "sqlite"
        self._lock = threading.RLock()

        if is_postgres_dsn(self.raw_target):
            self.backend = "postgresql"
            self._connect_postgres()
        else:
            if self.raw_target != ":memory:":
                Path(self.raw_target).parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(self.raw_target, check_same_thread=check_same_thread)
            self._conn.row_factory = sqlite3.Row

    def _connect_postgres(self) -> None:
        self.driver, self._conn = _open_psycopg_connection(
            self.raw_target, connect_timeout=self.connect_timeout
        )
        if self.pg_schema:
            self._ensure_pg_schema(self.pg_schema)

    def _reconnect_if_closed(self) -> None:
        if not self.is_postgres:
            return
        closed = getattr(self._conn, "closed", False)
        if closed:
            self._connect_postgres()

    @property
    def is_postgres(self) -> bool:
        return self.backend == "postgresql"

    def _ensure_pg_schema(self, schema: str) -> None:
        cur = self._conn.cursor()
        try:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            cur.execute(f'SET search_path TO "{schema}", public')
            self._conn.commit()
        finally:
            cur.close()

    def execute(self, sql: str, params: Sequence[Any] = ()) -> Any:
        with self._lock:
            if not self.is_postgres:
                return self._conn.execute(sql, params)
            pg_sql = translate_qmark_to_pyformat(sql)
            self._reconnect_if_closed()
            try:
                cur = self._conn.cursor()
                cur.execute(pg_sql, tuple(params) if params else None)
                return cur
            except Exception as exc:
                # Reconnect once if PostgreSQL primary failed over / dropped idle TCP socket
                if getattr(self._conn, "closed", False) or "closed" in str(exc).lower() or "terminating connection" in str(exc).lower():
                    try:
                        self._conn.close()
                    except Exception:
                        pass
                    self._connect_postgres()
                    cur = self._conn.cursor()
                    cur.execute(pg_sql, tuple(params) if params else None)
                    return cur
                try:
                    self._conn.rollback()
                except Exception:
                    pass
                raise

    def executemany(self, sql: str, seq_of_params: Sequence[Sequence[Any]]) -> Any:
        rows = list(seq_of_params)
        if not rows:
            return None
        with self._lock:
            if not self.is_postgres:
                return self._conn.executemany(sql, rows)
            pg_sql = translate_qmark_to_pyformat(sql)
            self._reconnect_if_closed()
            cur = self._conn.cursor()
            cur.executemany(pg_sql, [tuple(r) for r in rows])
            return cur

    def executescript(self, ddl: str) -> None:
        with self._lock:
            if not self.is_postgres:
                self._conn.executescript(ddl)
                return
            self._reconnect_if_closed()
            cur = self._conn.cursor()
            try:
                for stmt in translate_sqlite_ddl_to_postgres(ddl):
                    cur.execute(stmt)
                self._conn.commit()
            finally:
                cur.close()

    def ensure_column_exists(self, table: str, column: str, col_type: str = "TEXT") -> None:
        """Safe additive column migration for both SQLite and PostgreSQL."""
        with self._lock:
            if self.is_postgres:
                self.execute(f'ALTER TABLE "{table}" ADD COLUMN IF NOT EXISTS "{column}" {col_type}')
                self.commit()
            else:
                cols = {row["name"] for row in self.execute(f"PRAGMA table_info({table})").fetchall()}
                if column not in cols:
                    self.execute(f"ALTER TABLE {table} ADD COLUMN {column} {col_type}")
                    self.commit()

    def try_advisory_lock(self, lock_name: str) -> bool:
        """Attempt non-blocking PostgreSQL session advisory lock (always True for local SQLite)."""
        if not self.is_postgres:
            return True
        with self._lock:
            key = advisory_lock_key(lock_name)
            row = self.execute("SELECT pg_try_advisory_lock(?) AS locked", (key,)).fetchone()
            return bool(row and row["locked"])

    def release_advisory_lock(self, lock_name: str) -> bool:
        """Release PostgreSQL session advisory lock."""
        if not self.is_postgres:
            return True
        with self._lock:
            key = advisory_lock_key(lock_name)
            row = self.execute("SELECT pg_advisory_unlock(?) AS unlocked", (key,)).fetchone()
            return bool(row and row["unlocked"])

    @contextmanager
    def advisory_lock(self, lock_name: str) -> Iterator[bool]:
        """Context manager acquiring a distributed PostgreSQL advisory lock (non-blocking)."""
        acquired = self.try_advisory_lock(lock_name)
        try:
            yield acquired
        finally:
            if acquired:
                try:
                    self.release_advisory_lock(lock_name)
                except Exception:
                    pass

    def commit(self) -> None:
        with self._lock:
            self._conn.commit()

    def rollback(self) -> None:
        with self._lock:
            self._conn.rollback()

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def check_postgres_health(dsn: str, connect_timeout: int = 5) -> tuple[bool, str, bool]:
    """Verify PostgreSQL connectivity and check if node is read-write primary or read-only standby.

    Returns `(is_ok, message, is_read_only_standby)`.
    """
    conn_wrap: DBConnection | None = None
    try:
        conn_wrap = DBConnection(dsn, connect_timeout=connect_timeout)
        row = conn_wrap.execute(
            "SELECT 1 AS ok, pg_is_in_recovery() AS in_recovery, current_database() AS db_name"
        ).fetchone()
        if not row or int(row["ok"]) != 1:
            return False, "PostgreSQL health query returned unexpected result", False
        in_rec = bool(row["in_recovery"])
        db_name = str(row["db_name"])
        if in_rec:
            return (
                False,
                f"PostgreSQL connected to read-only standby ({db_name}); primary required for writes",
                True,
            )
        return True, f"PostgreSQL primary read-write ok ({db_name})", False
    except Exception as exc:
        return False, f"PostgreSQL connection error: {exc}", False
    finally:
        if conn_wrap is not None:
            try:
                conn_wrap.close()
            except Exception:
                pass
