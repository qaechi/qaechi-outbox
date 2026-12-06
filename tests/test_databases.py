"""The outbox against real PostgreSQL and MySQL, through each supported driver.

Set QAECHI_TEST_POSTGRES_URL (postgresql://user:pass@host:port/db) and QAECHI_TEST_MYSQL_URL
(mysql://user:pass@host:port/db) to run them; CI does and fails if any is skipped.
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import timedelta
from urllib.parse import urlsplit

import pytest
from qaechi.contracts import JobMessage, JobRequest, Topics

from qaechi import outbox

PG_URL = os.environ.get("QAECHI_TEST_POSTGRES_URL")
MYSQL_URL = os.environ.get("QAECHI_TEST_MYSQL_URL")
TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"


class Backend:
    """Opens connections in a transaction (`connect`) and checks the table on its own."""

    dialect: str

    def __init__(self, url: str) -> None:
        self.url = url

    def raw(self, autocommit: bool):
        raise NotImplementedError

    def connect(self):
        return self.raw(autocommit=False)

    def autocommit_connection(self):
        return self.raw(autocommit=True)

    def commit(self, conn) -> None:
        conn.commit()

    def rollback(self, conn) -> None:
        conn.rollback()

    def close(self, conn) -> None:
        conn.close()

    def query(self, sql: str, params=()) -> list[tuple]:
        conn = self.raw(autocommit=True)
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return list(cur.fetchall()) if cur.description else []
        finally:
            conn.close()

    def age_rows(self, table: str, days: int) -> None:
        raise NotImplementedError


class Postgres(Backend):
    dialect = "postgresql"

    def raw(self, autocommit: bool):
        import psycopg

        return psycopg.connect(self.url, autocommit=autocommit)

    def age_rows(self, table: str, days: int) -> None:
        self.query(f"UPDATE {table} SET created_at = now() - make_interval(days => %s)", (days,))


class MySQL(Backend):
    dialect = "mysql"

    def raw(self, autocommit: bool):
        import pymysql

        u = urlsplit(self.url)
        return pymysql.connect(host=u.hostname, port=u.port or 3306, user=u.username,
                               password=u.password or "", database=u.path.lstrip("/"),
                               autocommit=autocommit)

    def age_rows(self, table: str, days: int) -> None:
        self.query(f"UPDATE {table} SET created_at = NOW(6) - INTERVAL %s DAY", (days,))


class SqlAlchemy(Backend):
    """SQLAlchemy 2 connections on the same database, checked through the raw backend."""

    def __init__(self, raw: Backend, driver_url: str) -> None:
        super().__init__(raw.url)
        import sqlalchemy

        self.base = raw
        self.dialect = raw.dialect
        self.engine = sqlalchemy.create_engine(driver_url)

    def connect(self):
        return self.engine.connect()  # begins a transaction on first use

    def autocommit_connection(self):
        return self.engine.connect().execution_options(isolation_level="AUTOCOMMIT")

    def query(self, sql, params=()):
        return self.base.query(sql, params)

    def age_rows(self, table, days):
        self.base.age_rows(table, days)


def _backends():
    out = []
    if PG_URL:
        pg = Postgres(PG_URL)
        out += [pytest.param(lambda: pg, id="postgresql-psycopg"),
                pytest.param(lambda: SqlAlchemy(pg, _sa_url(PG_URL, "postgresql+psycopg")),
                             id="postgresql-sqlalchemy")]
    else:
        out += [pytest.param(None, id="postgresql",
                             marks=pytest.mark.skip(reason="QAECHI_TEST_POSTGRES_URL not set"))]
    if MYSQL_URL:
        my = MySQL(MYSQL_URL)
        out += [pytest.param(lambda: my, id="mysql-pymysql"),
                pytest.param(lambda: SqlAlchemy(my, _sa_url(MYSQL_URL, "mysql+pymysql")),
                             id="mysql-sqlalchemy")]
    else:
        out += [pytest.param(None, id="mysql",
                             marks=pytest.mark.skip(reason="QAECHI_TEST_MYSQL_URL not set"))]
    return out


def _sa_url(url: str, scheme: str) -> str:
    return scheme + url[url.index("://"):]


def _psycopg_backends():
    # psycopg 3 transaction() blocks: PostgreSQL through psycopg only, so no other backend is
    # parametrized just to be skipped (CI fails on any skip).
    if PG_URL:
        pg = Postgres(PG_URL)
        return [pytest.param(lambda: pg, id="postgresql-psycopg")]
    return [pytest.param(None, id="postgresql",
                         marks=pytest.mark.skip(reason="QAECHI_TEST_POSTGRES_URL not set"))]


@pytest.fixture(params=_backends())
def db(request):
    return request.param()


@pytest.fixture(params=_psycopg_backends())
def pg(request):
    return request.param()


def _new_table(db):
    name = f"outbox_{uuid.uuid4().hex[:10]}"
    conn = db.autocommit_connection()
    try:
        outbox.create_table(conn, table=name)
        outbox.create_table(conn, table=name)  # IF NOT EXISTS: a second run changes nothing
    finally:
        db.close(conn)
    return name


@pytest.fixture
def table(db):
    name = _new_table(db)
    yield name
    db.query(f"DROP TABLE {name}")


@pytest.fixture
def pg_table(pg):
    name = _new_table(pg)
    yield name
    pg.query(f"DROP TABLE {name}")


def _request(document_id: str = "inv-2026-0042") -> JobRequest:
    return JobRequest(document_id=document_id, source="invoices/0042.pdf", doc_type="invoice")


def _rows(db, table):
    rows = db.query(f"SELECT id, aggregatetype, aggregateid, type, payload, traceparent, "
                    f"created_at FROM {table} ORDER BY created_at")
    return [(str(r[0]), r[1], r[2], r[3], r[4] if isinstance(r[4], dict) else json.loads(r[4]),
             r[5], r[6]) for r in rows]


def test_request_commits_with_your_data(db, table):
    conn = db.connect()
    try:
        job_id = outbox.add_parse_request(conn, _request(), table=table, traceparent=TRACEPARENT)
        batch = outbox.add_parse_request(conn, _request("inv-2"), table=table, run_id="run-7",
                                         topic=Topics.BATCH_JOBS, traceparent="not-a-trace")
        assert db.query(f"SELECT count(*) FROM {table}")[0][0] == 0  # not visible before commit
        db.commit(conn)
    finally:
        db.close(conn)
    rows = {r[2]: r for r in _rows(db, table)}
    row_id, topic, key, type_, payload, traceparent, created_at = rows["inv-2026-0042"]
    assert uuid.UUID(row_id)
    assert (topic, type_, traceparent) == (Topics.JOBS, "JobMessage", TRACEPARENT)
    assert created_at is not None
    message = JobMessage.model_validate(payload)
    assert message.job_id == job_id and job_id.startswith("qo-")
    assert message.request == _request()
    assert payload["specVersion"] == "1" and "runId" not in payload
    _, topic, _, _, payload, traceparent, _ = rows["inv-2"]
    assert (topic, payload["jobId"], payload["runId"], traceparent) == (
        Topics.BATCH_JOBS, batch, "run-7", None)


def test_rollback_leaves_no_request(db, table):
    conn = db.connect()
    try:
        outbox.add_parse_request(conn, _request(), table=table)
        db.rollback(conn)
    finally:
        db.close(conn)
    assert _rows(db, table) == []


def test_autocommit_is_refused(db, table):
    conn = db.autocommit_connection()
    try:
        with pytest.raises(outbox.NoTransactionError):
            outbox.add_parse_request(conn, _request(), table=table)
    finally:
        db.close(conn)
    assert _rows(db, table) == []


def test_psycopg_transaction_block_commits_with_it(pg, pg_table):
    conn = pg.autocommit_connection()
    try:
        with conn.transaction():
            job_id = outbox.add_parse_request(conn, _request(), table=pg_table)
            with conn.transaction():  # a savepoint inside the block works too
                outbox.add_parse_request(conn, _request("inv-2"), table=pg_table)
            assert pg.query(f"SELECT count(*) FROM {pg_table}")[0][0] == 0
    finally:
        pg.close(conn)
    rows = _rows(pg, pg_table)
    assert sorted(r[2] for r in rows) == ["inv-2", "inv-2026-0042"]
    assert job_id in {r[4]["jobId"] for r in rows}


def test_psycopg_transaction_block_rolls_back_with_it(pg, pg_table):
    conn = pg.autocommit_connection()
    try:
        with pytest.raises(RuntimeError), conn.transaction():
            outbox.add_parse_request(conn, _request(), table=pg_table)
            raise RuntimeError("your own write failed")
        with pytest.raises(outbox.NoTransactionError):  # the block is over: autocommit again
            outbox.add_parse_request(conn, _request(), table=pg_table)
    finally:
        pg.close(conn)
    assert _rows(pg, pg_table) == []


def test_dict_request_and_own_message(db, table):
    conn = db.connect()
    try:
        outbox.add_parse_request(conn, {"documentId": "d-1", "source": "a.pdf",
                                        "docType": "invoice"}, table=table, job_id_prefix="qo-b-")
        own = JobMessage(job_id="my-own-id", request=_request("d-2"))
        outbox.add_job_message(conn, own, table=table)
        db.commit(conn)
    finally:
        db.close(conn)
    ids = sorted(r[4]["jobId"] for r in _rows(db, table))
    assert ids[0] == "my-own-id" and ids[1].startswith("qo-b-")


def test_delete_after_insert_keeps_the_table_empty(db, table):
    conn = db.connect()
    try:
        job_id = outbox.add_parse_request(conn, _request(), table=table, delete_after_insert=True)
        db.commit(conn)
    finally:
        db.close(conn)
    assert job_id.startswith("qo-")
    assert _rows(db, table) == []


def test_purge_deletes_old_rows_in_batches(db, table):
    conn = db.connect()
    try:
        for i in range(5):
            outbox.add_parse_request(conn, _request(f"old-{i}"), table=table)
        db.commit(conn)
    finally:
        db.close(conn)
    db.age_rows(table, days=30)
    conn = db.connect()
    try:
        outbox.add_parse_request(conn, _request("new"), table=table)
        db.commit(conn)
    finally:
        db.close(conn)

    conn = db.autocommit_connection()
    try:
        assert outbox.purge(conn, timedelta(days=60), table=table) == 0
        assert outbox.purge(conn, timedelta(days=7), batch_size=2, table=table) == 5
        assert outbox.purge(conn, table=table) == 0
    finally:
        db.close(conn)
    assert [r[2] for r in _rows(db, table)] == ["new"]


def _sqlalchemy_backends():
    return [p for p in _backends() if p.values[0] is None or "sqlalchemy" in p.id]


@pytest.mark.parametrize("make", _sqlalchemy_backends())
def test_sqlalchemy_session(make):
    from sqlalchemy.orm import Session

    db = make()
    name = f"outbox_{uuid.uuid4().hex[:10]}"
    with db.engine.begin() as conn:
        outbox.create_table(conn, table=name)
    try:
        with Session(db.engine) as session, session.begin():
            job_id = outbox.add_parse_request(session, _request(), table=name)
        assert [r[4]["jobId"] for r in _rows(db, name)] == [job_id]
    finally:
        db.query(f"DROP TABLE {name}")
