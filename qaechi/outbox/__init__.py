"""qaechi-outbox: request qaechi parse jobs in your own database transaction.

    from qaechi.contracts import JobRequest
    from qaechi.outbox import add_parse_request

    with psycopg.connect(dsn) as conn:          # one transaction
        conn.execute("INSERT INTO invoices ...")
        job_id = add_parse_request(conn, JobRequest(
            document_id="inv-2026-0042", source="s3://bucket/0042.pdf", doc_type="invoice"))
    # committed together; a Debezium relay sends the job to Kafka

The table and job IDs are the same as those of the Java outbox, so one relay serves both.
"""

from ._outbox import (
    DEFAULT_JOB_ID_PREFIX,
    DEFAULT_TABLE,
    DIALECTS,
    TYPE,
    Dialect,
    NoTransactionError,
    add_job_message,
    add_parse_request,
    create_table,
    ddl,
    new_job_id,
    owns,
    purge,
)

__version__ = "0.0.0"  # x-release-please-version

__all__ = [
    "DEFAULT_JOB_ID_PREFIX",
    "DEFAULT_TABLE",
    "DIALECTS",
    "TYPE",
    "Dialect",
    "NoTransactionError",
    "add_job_message",
    "add_parse_request",
    "create_table",
    "ddl",
    "new_job_id",
    "owns",
    "purge",
]
