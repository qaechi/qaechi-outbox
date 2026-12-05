-- qaechi outbox table for MySQL 8.4 and later. Column names are those Debezium's outbox
-- EventRouter expects by default: aggregatetype routes to the topic, aggregateid is the Kafka
-- key, payload is the message, traceparent goes to a Kafka header.
CREATE TABLE IF NOT EXISTS qaechi_outbox (
  id            char(36)     NOT NULL PRIMARY KEY,
  aggregatetype varchar(64)  NOT NULL,
  aggregateid   varchar(200) NOT NULL,
  type          varchar(64)  NOT NULL,
  payload       json         NOT NULL,
  traceparent   varchar(55)  NULL,
  created_at    timestamp(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  KEY qaechi_outbox_created_at (created_at)
);
