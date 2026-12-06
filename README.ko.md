# qaechi-outbox

[qaechi](https://qaechi.github.io/ko/) 파싱 작업을 업무 데이터베이스 트랜잭션 안에서 요청합니다. 요청은
업무 행과 함께 커밋되거나 함께 롤백되며, Kafka로 가는 도중에 사라지지 않습니다.

[English](README.md) | [모듈 구성](https://qaechi.github.io/ko/modules/)

```bash
pip install qaechi-outbox
```

```python
import psycopg
from qaechi.contracts import FieldSpec, JobRequest
from qaechi.outbox import add_parse_request

with psycopg.connect(dsn) as conn:        # 트랜잭션 하나, 블록이 끝날 때 커밋
    conn.execute("INSERT INTO contracts (id, path) VALUES (%s, %s)", (contract_id, path))
    job_id = add_parse_request(conn, JobRequest(
        document_id=contract_id, source=path, doc_type="contract",
        fields=[FieldSpec(name="party"), FieldSpec(name="amount", kind="number")]))
    conn.execute("UPDATE contracts SET parse_job_id = %s WHERE id = %s", (job_id, contract_id))
```

```text
업무 트랜잭션 ──INSERT──▶ qaechi_outbox ──CDC relay─▶ qaechi.parse.jobs ──▶ qaechi-parser worker
                                                                                  │
결과 구독자 ◀─────────────────────────── qaechi.parse.results ◀───────────────────┘
```

테이블, SQL, 작업 ID는 Java outbox(`io.github.qaechi:qaechi-outbox`)와 같습니다. Python 서비스와 Java
서비스가 테이블 하나와 릴레이 하나를 함께 쓸 수 있습니다.

## 연결

| 연결 | 데이터베이스 |
|---|---|
| psycopg 3 `Connection` | PostgreSQL 13 이상 |
| PyMySQL `Connection` | MySQL 8.4 이상 |
| SQLAlchemy 2 `Connection` 또는 `Session` (psycopg, PyMySQL 등 `%s` 형식 드라이버) | PostgreSQL, MySQL |

의존성은 `qaechi-contracts` 하나이며, 드라이버는 사용하시는 것을 그대로 씁니다. 트랜잭션 안에서 호출하십시오.
자동 커밋을 끈 연결을 쓰거나, psycopg 3이라면 `autocommit=True` 연결에서 `with conn.transaction():` 블록
안에서 호출하면 됩니다(요청은 블록과 함께 커밋되거나 롤백됩니다). 트랜잭션 밖의 자동 커밋 연결은
`NoTransactionError`를 냅니다. outbox는 요청이 업무 데이터와 함께 커밋되어야 의미가 있기 때문입니다.

```python
with Session(engine) as session, session.begin():
    session.add(contract)
    contract.parse_job_id = add_parse_request(session, request)
```

## 함수

| 함수 | |
|---|---|
| `add_parse_request(conn, request, *, topic=Topics.JOBS, run_id=None, ...) -> str` | 현재 트랜잭션에 INSERT 한 건. `request`는 `JobRequest` 또는 그 JSON 형태의 dict. 새 작업 ID를 돌려줍니다 |
| `add_job_message(conn, message, ...)` | 작업 ID를 직접 정한 `JobMessage`를 씁니다 |
| `ddl(dialect="postgresql", table="qaechi_outbox") -> str` | 마이그레이션 도구에 넣을 `CREATE TABLE`, `CREATE INDEX`. `dialect`는 `postgresql` 또는 `mysql` |
| `create_table(conn, *, table=...)` | `ddl()`을 실행합니다(`IF NOT EXISTS`). 테스트와 작은 환경용 |
| `purge(conn, older_than=timedelta(days=7), *, batch_size=1000) -> int` | 오래된 행을 배치로 지우고 지운 수를 돌려줍니다 |
| `new_job_id(prefix="qo-")`, `owns(job_id, prefix="qo-")` | 작업 ID는 접두사와 UUID입니다 |

`add_parse_request`, `add_job_message`의 키워드 인자:

| 인자 | 기본값 | |
|---|---|---|
| `topic` | `qaechi.parse.jobs` | 요청이 가는 토픽(`aggregatetype`), 64자 이하. 예: `Topics.BATCH_JOBS` |
| `run_id` | 없음 | 배치 실행 ID. 결과 이벤트에 그대로 돌아옵니다 |
| `table` | `qaechi_outbox` | `schema.name` 형식도 됩니다 |
| `job_id_prefix` | `qo-` | 서비스마다 따로 두고(예: `qo-contracts-`) `owns()`로 자기 결과만 고릅니다 |
| `traceparent` | 현재 OpenTelemetry span | W3C trace context. Kafka 헤더로 옮겨져 파싱 작업이 같은 트레이스에 이어집니다. 형식이 맞지 않으면 넣지 않습니다 |
| `delete_after_insert` | `False` | 같은 트랜잭션에서 행을 바로 지웁니다. 릴레이는 WAL에서 INSERT를 그대로 읽습니다 |
| `dialect` | 연결에서 판단 | `postgresql` 또는 `mysql` |

## 결과

작업 ID는 커밋 전에 만들어지므로 업무 행에 함께 저장하십시오. 전달은 최소 한 번(at-least-once)입니다.
worker는 이미 끝낸 작업 ID를 건너뛰고, 결과 구독자는 작업 ID 기준으로 갱신해야 같은 이벤트가 다시 와도
바뀌는 것이 없습니다.

```python
from qaechi.contracts import ResultEvent
from qaechi.outbox import owns

event = ResultEvent.model_validate_json(record.value())   # qaechi.parse.results에서
if owns(event.job_id, "qo-contracts-"):
    mark_parsed(event.job_id, event.result_id, event.status)
```

## 운영

- **테이블**: `ddl("postgresql")` 또는 `ddl("mysql")`을 마이그레이션에 넣으십시오. 열 이름은 CDC relay가
  읽는 일반적인 outbox 형식을 따릅니다. `aggregatetype`은 토픽, `aggregateid`(`documentId`)는 Kafka 키,
  `payload`는 `JobMessage`, `traceparent`는 헤더가 됩니다.
- **릴레이**: 이 테이블에 CDC relay를 붙여 행을 Kafka로 보냅니다. 고객사 환경에 맞춘 구성과 운영은
  [엔터프라이즈 구축](https://qaechi.github.io/ko/enterprise/)에서 함께 진행합니다.
- **정리**: `purge()`를 자동 커밋 연결로 주기 실행(cron, Celery beat)하면 배치마다 따로 커밋되어 잠금이
  길어지지 않습니다. 릴레이는 행이 정리되기 훨씬 전에 읽습니다.

## 라이선스

Apache-2.0. [LICENSE](LICENSE)를 참고하십시오.
