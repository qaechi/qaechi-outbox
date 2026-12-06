# qaechi-outbox

Request [qaechi](https://qaechi.github.io/) parse jobs inside your own database transaction. The
request commits with your row, or rolls back with it, and is never lost on the way to Kafka.

[한국어](README.ko.md) | [How the modules fit together](https://qaechi.github.io/modules/)

```bash
pip install qaechi-outbox
```

```python
import psycopg
from qaechi.contracts import FieldSpec, JobRequest
from qaechi.outbox import add_parse_request

with psycopg.connect(dsn) as conn:        # one transaction, committed at the end of the block
    conn.execute("INSERT INTO contracts (id, path) VALUES (%s, %s)", (contract_id, path))
    job_id = add_parse_request(conn, JobRequest(
        document_id=contract_id, source=path, doc_type="contract",
        fields=[FieldSpec(name="party"), FieldSpec(name="amount", kind="number")]))
    conn.execute("UPDATE contracts SET parse_job_id = %s WHERE id = %s", (job_id, contract_id))
```

```text
your transaction ──INSERT──▶ qaechi_outbox ──CDC relay─▶ qaechi.parse.jobs ──▶ qaechi-parser worker
                                                                                     │
your result consumer ◀───────────────────── qaechi.parse.results ◀───────────────────┘
```

The table, the SQL and the job IDs are those of the Java outbox (`io.github.qaechi:qaechi-outbox`),
so a Python and a Java service can share one table and one relay.

## Connections

| Connection | Database |
|---|---|
| psycopg 3 `Connection` | PostgreSQL 13 and later |
| PyMySQL `Connection` | MySQL 8.4 and later |
| SQLAlchemy 2 `Connection` or `Session` (psycopg, PyMySQL and other `%s` drivers) | PostgreSQL, MySQL |

The only dependency is `qaechi-contracts`; your driver is yours. Call it inside a transaction: a
connection with autocommit off, or with psycopg 3 an `autocommit=True` connection inside
`with conn.transaction():` (the request commits or rolls back with the block). An autocommit
connection outside a transaction raises `NoTransactionError`: the point of an outbox is that the
request commits with your data.

```python
with Session(engine) as session, session.begin():
    session.add(contract)
    contract.parse_job_id = add_parse_request(session, request)
```

## Functions

| Function | |
|---|---|
| `add_parse_request(conn, request, *, topic=Topics.JOBS, run_id=None, ...) -> str` | One INSERT in the current transaction. `request` is a `JobRequest` or its JSON as a dict. Returns the new job ID |
| `add_job_message(conn, message, ...)` | The same for a `JobMessage` with your own job ID |
| `ddl(dialect="postgresql", table="qaechi_outbox") -> str` | `CREATE TABLE` and `CREATE INDEX` for your migration tool. `dialect` is `postgresql` or `mysql` |
| `create_table(conn, *, table=...)` | Runs `ddl()` (`IF NOT EXISTS`), for tests and small setups |
| `purge(conn, older_than=timedelta(days=7), *, batch_size=1000) -> int` | Deletes old rows in batches; returns how many |
| `new_job_id(prefix="qo-")`, `owns(job_id, prefix="qo-")` | Job IDs are the prefix and a UUID |

Keyword arguments of `add_parse_request` and `add_job_message`:

| Argument | Default | |
|---|---|---|
| `topic` | `qaechi.parse.jobs` | Where the request is routed (`aggregatetype`), at most 64 characters. For example `Topics.BATCH_JOBS` |
| `run_id` | none | The batch run, returned as is in the result event |
| `table` | `qaechi_outbox` | Optionally `schema.name` |
| `job_id_prefix` | `qo-` | Give each service its own, for example `qo-contracts-`, and keep only its results with `owns()` |
| `traceparent` | the current OpenTelemetry span | W3C trace context, moved to a Kafka header so the parse job joins your trace. Invalid values are left out |
| `delete_after_insert` | `False` | Delete the row in the same transaction; the relay still reads the INSERT from the write-ahead log |
| `dialect` | from the connection | `postgresql` or `mysql` |

## Results

The job ID is made before the commit: keep it with your row. Delivery is at least once; a worker
skips a job ID it has already finished, and your consumer should update by job ID so a repeated
event changes nothing.

```python
from qaechi.contracts import ResultEvent
from qaechi.outbox import owns

event = ResultEvent.model_validate_json(record.value())   # from qaechi.parse.results
if owns(event.job_id, "qo-contracts-"):
    mark_parsed(event.job_id, event.result_id, event.status)
```

## Operations

- **Table**: put `ddl("postgresql")` or `ddl("mysql")` in your migration. The columns follow the common
  outbox layout that CDC relays read: `aggregatetype` is the topic, `aggregateid` (the
  `documentId`) the Kafka key, `payload` the `JobMessage`, `traceparent` a header.
- **Relay**: a CDC relay on this table carries the rows to Kafka. Setting it up and running it in
  your environment is part of an [enterprise build](https://qaechi.github.io/enterprise/).
- **Purge**: run `purge()` on a schedule (cron, Celery beat) with an autocommit connection, so each
  batch commits on its own. The relay reads a row long before it is purged.

## License

Apache-2.0. See [LICENSE](LICENSE).
