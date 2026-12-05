"""Tests that need no database: job IDs, DDL, arguments, payload and traceparent."""

import json
import re

import jsonschema
import pytest
from qaechi.contracts import JobMessage, JobRequest, schema_path

from qaechi import outbox
from qaechi.outbox import _outbox


def test_job_ids_have_the_prefix_and_a_uuid():
    job_id = outbox.new_job_id()
    assert re.fullmatch(r"qo-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[0-9a-f]{4}-[0-9a-f]{12}", job_id)
    assert outbox.new_job_id() != job_id
    assert outbox.new_job_id("qo-billing-").startswith("qo-billing-")
    assert outbox.owns(job_id)
    assert not outbox.owns(job_id, "qo-billing-")
    assert not outbox.owns(None)


@pytest.mark.parametrize("prefix", ["qo billing", "qo/", "ö-", "x" * 101])
def test_bad_prefixes_are_refused(prefix):
    with pytest.raises(ValueError):
        outbox.new_job_id(prefix)


def test_ddl_is_the_java_outbox_table():
    pg = outbox.ddl()
    assert "CREATE TABLE IF NOT EXISTS qaechi_outbox (" in pg
    assert "id            uuid         PRIMARY KEY" in pg
    assert "payload       jsonb        NOT NULL" in pg
    assert "CREATE INDEX IF NOT EXISTS qaechi_outbox_created_at ON qaechi_outbox (created_at)" in pg
    my = outbox.ddl("mysql")
    assert "id            char(36)     NOT NULL PRIMARY KEY" in my
    assert "payload       json         NOT NULL" in my
    assert "KEY qaechi_outbox_created_at (created_at)" in my


def test_ddl_renames_the_table_and_index():
    sql = outbox.ddl("postgresql", "app.job_outbox")
    assert "CREATE TABLE IF NOT EXISTS app.job_outbox (" in sql
    assert "CREATE INDEX IF NOT EXISTS job_outbox_created_at ON app.job_outbox (created_at)" in sql
    assert "qaechi_outbox" not in sql.replace("qaechi outbox", "")
    assert len(_outbox._statements(sql)) == 2
    assert len(_outbox._statements(outbox.ddl("mysql"))) == 1


@pytest.mark.parametrize("table", ["", "a.b.c", "x; DROP TABLE y", "1abc", "a-b", "t" * 64])
def test_bad_table_names_are_refused(table):
    with pytest.raises(ValueError):
        outbox.ddl("postgresql", table)


def test_unknown_dialect_is_refused():
    with pytest.raises(ValueError):
        outbox.ddl("oracle")


def test_unsupported_connections_are_refused():
    with pytest.raises(TypeError, match="psycopg 3 or PyMySQL"):
        outbox.add_parse_request(object(), _request())


def test_traceparent_is_kept_only_when_valid():
    good = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    assert _outbox._traceparent(good) == good
    assert _outbox._traceparent("00-0AF7651916CD43DD8448EB211C80319C-b7ad6b7169203331-01") is None
    assert _outbox._traceparent("") is None
    assert _outbox._traceparent("rubbish") is None


def test_traceparent_comes_from_the_current_span():
    trace = pytest.importorskip("opentelemetry.sdk.trace")
    tracer = trace.TracerProvider().get_tracer("test")
    with tracer.start_as_current_span("request") as span:
        ctx = span.get_span_context()
        value = _outbox._traceparent(None)
    assert value == f"00-{ctx.trace_id:032x}-{ctx.span_id:016x}-{int(ctx.trace_flags):02x}"
    assert _outbox._traceparent(None) is None  # no span


def test_payload_is_a_valid_job_message_without_nulls():
    message = JobMessage(job_id="qo-1", request=_request(), run_id=None)
    payload = message.model_dump_json(by_alias=True, exclude_none=True)
    data = json.loads(payload)
    schema = json.loads(schema_path("job-message").read_text("utf-8"))
    jsonschema.validate(data, schema)
    assert data["specVersion"] == "1"
    assert data["jobId"] == "qo-1"
    assert "runId" not in data and "period" not in data["request"]
    assert JobMessage.model_validate_json(payload) == message


def _request() -> JobRequest:
    return JobRequest(document_id="inv-2026-0042", source="invoices/0042.pdf", doc_type="invoice")
