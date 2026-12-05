-- qaechi outbox table for PostgreSQL. Column names are those Debezium's outbox EventRouter
-- expects by default: aggregatetype routes to the topic, aggregateid is the Kafka key, payload
-- is the message, traceparent goes to a Kafka header.
CREATE TABLE IF NOT EXISTS qaechi_outbox (
  id            uuid         PRIMARY KEY,
  aggregatetype varchar(64)  NOT NULL,
  aggregateid   varchar(200) NOT NULL,
  type          varchar(64)  NOT NULL,
  payload       jsonb        NOT NULL,
  traceparent   varchar(55),
  created_at    timestamptz  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS qaechi_outbox_created_at ON qaechi_outbox (created_at);
