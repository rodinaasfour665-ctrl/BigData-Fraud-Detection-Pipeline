# Change Log / Diff-Style Summary

## `docker-compose.yml`

- Added `cassandra` service with port `9042`, persistent volume, and healthcheck.
- Added Kafka healthcheck and enabled topic auto-creation.
- Added Cassandra/Kafka environment variables to Storm containers.
- Mounted `./cassandra_store:/cassandra_store` into Storm containers so the Cassandra bolt import works.
- Added explicit Flume command to run `fraud_agent` using `flume/flume.conf`.
- Added named volume `cassandra_data`.

## `cassandra_store/cassandra_bolt.py`

- Replaced hardcoded `127.0.0.1` with `CASSANDRA_HOSTS` and `CASSANDRA_PORT` environment variables.
- Added safe keyspace/table identifier validation.
- Added automatic keyspace/table creation for demo/local reliability.
- Replaced old `location` field with `country` to match producers and fraud rules.
- Added persistence of `source`, `event_time`, and `reason`.
- Added safer cleanup behavior.

## `producers/atm_producer.py` and `producers/online_producer.py`

- Replaced hardcoded Kafka broker/topic with `KAFKA_BOOTSTRAP_SERVERS` and `KAFKA_TOPIC`.
- Normalized `user_id` as string and `amount` as float for schema consistency.
- Added Kafka message keys using `user_id`.
- Added startup print showing broker/topic.

## `topology/kafka_spout.py`

- Replaced hardcoded Kafka settings with environment variables.
- Added explicit `enable_auto_commit=True`.
- Added cleanup to close the consumer.
- Improved log message to show broker/topic/group.

## `topology/fraud_bolt.py`

- Replaced hardcoded threshold and allowed countries with environment variables.
- Cast `amount` safely to `float`.
- Preserved original fraud logic: amount threshold and unknown country detection.

## `topology/fraud_topology.py`

- Added robust import path setup for `/topology`, project root, and `/`.
- Added clean `main()` entry point.
- Passed `reason` to `CassandraBolt`, not only `is_fraud`.
- Added idle sleep when Kafka has no message.
- Added `KeyboardInterrupt` cleanup.

## `topology/logger_bolt.py`

- Added `STORM_LOG_FILE` environment override.
- Renamed output time field to `event_time` for consistency with Cassandra.
- Writes boolean `is_fraud` consistently.

## `topology/alert_bolt.py`

- Cast `amount` safely before currency formatting.

## `flume/flume.conf`

- Kept Kafka source -> memory channel -> file roll sink.
- Added comments clarifying that Flume stores raw Kafka events.
- Kept topic `transactions` and group `flume-fraud-group` aligned with the integration map.

## `databricks/fraud_analysis_notebook.py`

- Added Databricks widget support for configurable input path.
- Added guards for missing columns.
- Cast `amount` and `is_fraud` safely.
- Added `max_amount` summary.
- Clarified that expected input is the fraud-enriched Storm log.

## Documentation

- Rewrote `README.md` with architecture, data flow, schema, config, run order, and validation commands.
- Rewrote `SETUP_INSTRUCTIONS.md` to match the actual files and Docker services.
- Updated `flume/README.md` and `databricks/README.md`.

## Added Project Hygiene Files

- `.env.example`: documents configurable Kafka, Cassandra, fraud rule, and Databricks settings.
- `.gitignore`: excludes generated logs, virtual environments, caches, and local secrets.
- `requirements.txt`: host Python dependencies.
- `cassandra_schema.cql`: reference Cassandra schema.

## Generated Artifacts Removed from Corrected Package

- Virtual environments: `venv/`, `venv_new/`
- Python caches: `__pycache__/`, `*.pyc`
- Runtime logs: generated files under `logs/` and `logs/flume/`
