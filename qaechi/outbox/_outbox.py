"""Write parse requests to the outbox table in the caller's transaction.

The table, the SQL and the job IDs are the same as those of the Java outbox
(`io.github.qaechi:qaechi-outbox`), so one Debezium relay serves both.
"""

from __future__ import annotations

import re
import sys
import uuid
from datetime import timedelta
from importlib import resources
from typing import Any, Literal

from qaechi.contracts import JobMessage, JobRequest, Topics

DEFAULT_TABLE = "qaechi_outbox"
DEFAULT_JOB_ID_PREFIX = "qo-"
TYPE = "JobMessage"  # the value of the `type` column

Dialect = Literal["postgresql", "mysql"]
DIALECTS: tuple[str, ...] = ("postgresql", "mysql")

_IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_]{0,62}"
_TABLE = re.compile(rf"(?:{_IDENTIFIER}\.)?{_IDENTIFIER}")
_PREFIX = re.compile(r"[A-Za-z0-9._:-]{0,100}")
_TRACEPARENT = re.compile(r"[0-9a-f]{2}-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}")
_DDL_NAMES = re.compile(r"\bqaechi_outbox(_created_at)?\b")

_INSERT = {
    "postgresql": "INSERT INTO {t} (id, aggregatetype, aggregateid, type, payload, traceparent) "
                  "VALUES (%s, %s, %s, %s, CAST(%s AS jsonb), %s)",
    "mysql": "INSERT INTO {t} (id, aggregatetype, aggregateid, type, payload, traceparent) "
             "VALUES (%s, %s, %s, %s, CAST(%s AS JSON), %s)",
}
_PURGE = {
    "postgresql": "DELETE FROM {t} WHERE id IN (SELECT id FROM {t} "
                  "WHERE created_at < now() - make_interval(secs => %s) LIMIT %s)",
    "mysql": "DELETE FROM {t} WHERE created_at < NOW(6) - INTERVAL %s SECOND LIMIT %s",
}


class NoTransactionError(RuntimeError):
    """The connection is in autocommit mode, so the request would not commit with your data."""


def new_job_id(prefix: str = DEFAULT_JOB_ID_PREFIX) -> str:
    """A new job ID: the prefix and a random UUID, for example `qo-0b6c...`."""
    return _check_prefix(prefix) + str(uuid.uuid4())


def owns(job_id: str | None, prefix: str = DEFAULT_JOB_ID_PREFIX) -> bool:
    """Whether a job ID (for example from a result event) was made with this prefix."""
    return job_id is not None and job_id.startswith(_check_prefix(prefix))


def add_parse_request(
    conn: Any,
    request: JobRequest | dict[str, Any],
    *,
    topic: str = Topics.JOBS,
    run_id: str | None = None,
    table: str = DEFAULT_TABLE,
    job_id_prefix: str = DEFAULT_JOB_ID_PREFIX,
    traceparent: str | None = None,
    delete_after_insert: bool = False,
    dialect: Dialect | None = None,
) -> str:
    """Request a parse job in the connection's current transaction and return its job ID.

    The row commits, or rolls back, with your own writes: commit as you always do. Keep the job ID
    with your own row to match the result event later.

    `conn` is a psycopg 3 or PyMySQL connection, or a SQLAlchemy 2 `Connection` or `Session` on
    PostgreSQL or MySQL. A connection in autocommit mode raises `NoTransactionError`.

    `traceparent` joins the parse job to your trace. Left out, it is taken from the current
    OpenTelemetry span when `opentelemetry-api` is installed. A value that is not a valid W3C
    traceparent is left out.
    """
    if not isinstance(request, JobRequest):
        request = JobRequest.model_validate(request)
    job_id = new_job_id(job_id_prefix)
    add_job_message(conn, JobMessage(job_id=job_id, request=request, run_id=run_id),
                    topic=topic, table=table, traceparent=traceparent,
                    delete_after_insert=delete_after_insert, dialect=dialect)
    return job_id


def add_job_message(
    conn: Any,
    message: JobMessage,
    *,
    topic: str = Topics.JOBS,
    table: str = DEFAULT_TABLE,
    traceparent: str | None = None,
    delete_after_insert: bool = False,
    dialect: Dialect | None = None,
) -> None:
    """Write a job message you made yourself, with your own job ID. See `add_parse_request`."""
    if not isinstance(message, JobMessage):
        raise TypeError("message must be a qaechi.contracts.JobMessage")
    if not topic or len(topic) > 64:
        raise ValueError("topic must be 1 to 64 characters")
    _check_table(table)
    db = _Db(conn, dialect)
    db.require_transaction()
    row_id = str(uuid.uuid4())
    # Nulls are left out, as the Java outbox writes them: the same bytes reach the worker.
    payload = message.model_dump_json(by_alias=True, exclude_none=True)
    db.execute(_INSERT[db.dialect].format(t=table),
               (row_id, topic, message.request.document_id, TYPE, payload,
                _traceparent(traceparent)))
    if delete_after_insert:
        # The INSERT stays in the write-ahead log (or binlog), which is all the relay reads.
        db.execute(f"DELETE FROM {table} WHERE id = %s", (row_id,))


def purge(
    conn: Any,
    older_than: timedelta = timedelta(days=7),
    *,
    batch_size: int = 1000,
    table: str = DEFAULT_TABLE,
    dialect: Dialect | None = None,
) -> int:
    """Delete rows older than `older_than` (by the database clock), in batches; return the count.

    The relay has read a row long before it is purged. On an autocommit connection each batch
    commits on its own, so a large backlog never holds locks for long; in a transaction, commit
    afterwards.
    """
    if older_than < timedelta(0) or batch_size < 1:
        raise ValueError("older_than must not be negative and batch_size must be positive")
    _check_table(table)
    db = _Db(conn, dialect)
    seconds = int(older_than.total_seconds())
    # PostgreSQL's make_interval takes double precision seconds.
    arg: int | float = float(seconds) if db.dialect == "postgresql" else seconds
    sql = _PURGE[db.dialect].format(t=table)
    total = 0
    while True:
        n = db.execute(sql, (arg, batch_size))
        total += n
        if n < batch_size:
            return total


def ddl(dialect: Dialect = "postgresql", table: str = DEFAULT_TABLE) -> str:
    """The CREATE TABLE and CREATE INDEX statements, for your migration tool (Alembic, Flyway)."""
    if dialect not in DIALECTS:
        raise ValueError(f"dialect must be one of {DIALECTS}: {dialect!r}")
    name = _check_table(table)
    base = name.rsplit(".", 1)[-1]
    sql = (resources.files("qaechi.outbox") / "sql" / f"{dialect}.sql").read_text("utf-8")
    return _DDL_NAMES.sub(lambda m: name if m.group(1) is None else f"{base}_created_at", sql)


def create_table(conn: Any, *, table: str = DEFAULT_TABLE, dialect: Dialect | None = None) -> None:
    """Run `ddl()` on a connection: creates the table and index if they do not exist yet.

    Prefer your migration tool in production. On a connection in a transaction, commit afterwards.
    """
    db = _Db(conn, dialect)
    for statement in _statements(ddl(db.dialect, table)):
        db.execute(statement, None)


def _statements(sql: str) -> list[str]:
    lines = [line for line in sql.splitlines() if not line.lstrip().startswith("--")]
    return [s.strip() for s in "\n".join(lines).split(";") if s.strip()]


def _check_table(table: str) -> str:
    if not isinstance(table, str) or not _TABLE.fullmatch(table):
        raise ValueError(f"table must be a plain name, optionally schema.name: {table!r}")
    return table


def _check_prefix(prefix: str) -> str:
    if not isinstance(prefix, str) or not _PREFIX.fullmatch(prefix):
        raise ValueError("job_id_prefix may hold letters, digits and . _ : - only (at most 100)")
    return prefix


def _traceparent(value: str | None) -> str | None:
    if value is None:
        value = _current_traceparent()
    return value if value is not None and _TRACEPARENT.fullmatch(value) else None


def _current_traceparent() -> str | None:
    if "opentelemetry" not in sys.modules:
        return None  # no tracing set up in this process
    try:
        from opentelemetry import propagate
    except ImportError:
        return None
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier.get("traceparent")


class _Db:
    """A psycopg 3, PyMySQL or SQLAlchemy connection seen through one small interface."""

    def __init__(self, conn: Any, dialect: str | None) -> None:
        if dialect is not None and dialect not in DIALECTS:
            raise ValueError(f"dialect must be one of {DIALECTS}: {dialect!r}")
        self.sqlalchemy = False
        sa_orm = sys.modules.get("sqlalchemy.orm")
        if sa_orm is not None and isinstance(conn, sa_orm.Session):
            conn = conn.connection()
        sa_engine = sys.modules.get("sqlalchemy.engine")
        if sa_engine is not None and isinstance(conn, sa_engine.Connection):
            self.sqlalchemy = True
            name = conn.dialect.name
            detected = name if name in DIALECTS else None
            if conn.dialect.paramstyle not in ("format", "pyformat"):
                raise TypeError(f"the {conn.dialect.driver} driver is not supported: its "
                                f"parameter style is {conn.dialect.paramstyle}")
        elif _is(conn, "psycopg", "Connection"):
            detected = "postgresql"
        elif _is(conn, "pymysql.connections", "Connection"):
            detected = "mysql"
        else:
            raise TypeError("conn must be a psycopg 3 or PyMySQL connection, or a SQLAlchemy "
                            f"Connection or Session: got {type(conn).__module__}."
                            f"{type(conn).__qualname__}")
        if detected is None and dialect is None:
            raise ValueError(f"no outbox table for {conn.dialect.name}; supported: {DIALECTS}")
        self.conn = conn
        self.dialect: str = dialect or detected  # type: ignore[assignment]

    def require_transaction(self) -> None:
        conn = self.conn
        if self.sqlalchemy:
            import sqlalchemy

            # SQLAlchemy 2 begins a transaction on first use; 1.x would autocommit the INSERT.
            if int(sqlalchemy.__version__.split(".")[0]) < 2 and not conn.in_transaction():
                raise NoTransactionError("begin a transaction first (conn.begin())")
            conn = conn.connection.dbapi_connection
        if _autocommit(conn):
            raise NoTransactionError("the outbox needs a transaction: turn autocommit off and "
                                     "commit the request with your own data")

    def execute(self, sql: str, params: tuple[Any, ...] | None) -> int:
        if self.sqlalchemy:
            return self.conn.exec_driver_sql(sql, params or ()).rowcount
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.rowcount


def _is(obj: Any, module: str, cls: str) -> bool:
    mod = sys.modules.get(module)
    return mod is not None and isinstance(obj, getattr(mod, cls))


def _autocommit(dbapi_conn: Any) -> bool:
    getter = getattr(dbapi_conn, "get_autocommit", None)  # PyMySQL, mysqlclient
    if callable(getter):
        return bool(getter())
    if not getattr(dbapi_conn, "autocommit", False):  # psycopg 2 and 3
        return False
    if _is(dbapi_conn, "psycopg", "Connection"):
        # psycopg 3 runs `with conn.transaction():` on an autocommit connection: the block
        # is open (or failed) when the server reports a transaction, not idle.
        from psycopg.pq import TransactionStatus

        status = dbapi_conn.info.transaction_status
        return status not in (TransactionStatus.INTRANS, TransactionStatus.INERROR)
    return True
