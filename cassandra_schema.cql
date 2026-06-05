CREATE KEYSPACE IF NOT EXISTS fraud_detection_db
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE fraud_detection_db;

CREATE TABLE IF NOT EXISTS transactions_log (
  transaction_id uuid PRIMARY KEY,
  user_id        text,
  source         text,
  amount         double,
  country        text,
  event_time     timestamp,
  is_fraud       boolean,
  reason         text
);
