# Audit Report — Big Data Fraud Detection Pipeline

## Short Audit Summary

The original repository contained a working idea but the integration was incomplete. The main pipeline was intended to be:

```text
Python producers -> Kafka topic transactions -> Storm-style processing -> logs + Cassandra
                                      └-------> Flume raw file sink
logs/storm_transactions.log -> Databricks analysis
```

The biggest issues were not Python syntax errors; they were integration/configuration mismatches across Docker, Cassandra, Kafka, Flume, and documentation.

## Problems Found

1. **Cassandra was referenced but not available in Docker Compose**
   - `SETUP_INSTRUCTIONS.md` referenced a `my-cassandra` container.
   - `cassandra_store/cassandra_bolt.py` attempted to connect to Cassandra.
   - `docker-compose.yml` did not define any Cassandra service.

2. **Cassandra import path was broken inside `storm-nimbus`**
   - `docker-compose.yml` mounted only `./topology:/topology` and `./logs:/logs`.
   - `fraud_topology.py` imports `cassandra_store.cassandra_bolt`.
   - `cassandra_store/` was not mounted into the container, so the topology could fail with `ModuleNotFoundError: cassandra_store`.

3. **Schema mismatch: `country` vs `location`**
   - Producers emitted `country`.
   - Fraud rules and alert output used `country`.
   - Cassandra schema expected `location`.
   - The Cassandra bolt wrote `location = data.get('location', 'N/A')`, which would store `N/A` for every transaction.

4. **Cassandra table did not store important enriched fields**
   - The old schema stored only `transaction_id`, `user_id`, `amount`, `location`, `timestamp`, `is_fraud`.
   - It did not store `source`, `country`, or `reason`, even though those are needed for downstream audit and analysis.

5. **Hardcoded service addresses made host/container execution confusing**
   - Producers used `localhost:9092`, which is correct from the host.
   - Storm spout used `kafka:29092`, which is correct inside Docker.
   - The difference was not configurable or documented clearly.
   - Cassandra used `127.0.0.1`, which is wrong inside `storm-nimbus` because Cassandra is a separate container.

6. **Flume service had config mounted but no explicit agent command**
   - `flume/flume.conf` existed.
   - The Compose service did not explicitly run `flume-ng agent --conf-file ... --name fraud_agent`.

7. **Documentation was inconsistent**
   - `README.md` recommended running topology in `storm-nimbus`.
   - `SETUP_INSTRUCTIONS.md` recommended running `python topology/fraud_topology.py` locally and referenced a non-existing producer `transaction_producer.py`.
   - Actual producers were `atm_producer.py` and `online_producer.py`.

8. **Databricks notebook expected enriched fraud fields but docs mentioned Flume output**
   - Flume output contains raw Kafka transactions only.
   - `fraud_analysis_notebook.py` expects `is_fraud`, which only exists in `logs/storm_transactions.log`.

9. **Generated artifacts were bundled with the source**
   - `venv/`, `venv_new/`, `__pycache__/`, `.pyc`, and many generated logs were included.
   - These are runtime/build artifacts, not source files.

## Files Changed or Added

### Changed

- `docker-compose.yml`
- `README.md`
- `SETUP_INSTRUCTIONS.md`
- `producers/atm_producer.py`
- `producers/online_producer.py`
- `topology/kafka_spout.py`
- `topology/fraud_bolt.py`
- `topology/fraud_topology.py`
- `topology/logger_bolt.py`
- `topology/alert_bolt.py`
- `cassandra_store/cassandra_bolt.py`
- `flume/flume.conf`
- `flume/README.md`
- `databricks/fraud_analysis_notebook.py`
- `databricks/README.md`

### Added

- `.env.example`
- `.gitignore`
- `requirements.txt`
- `cassandra_schema.cql`
- `AUDIT_REPORT.md`
- `CHANGELOG_DIFF_SUMMARY.md`

### Removed from corrected package as generated artifacts

- `venv/`
- `venv_new/`
- `__pycache__/`
- `*.pyc`
- generated files under `logs/` and `logs/flume/`

## Final Integration Map

```text
ATM Producer / Online Producer
       |
       v
Kafka topic: transactions
       |
       +--> Storm-style runner in storm-nimbus
       |        |
       |        v
       |    FraudDetectionBolt
       |        |
       |        +--> AlertBolt -> console fraud alert
       |        +--> LoggerBolt -> logs/storm_transactions.log
       |        +--> CassandraBolt -> fraud_detection_db.transactions_log
       |
       +--> Flume -> logs/flume/* raw transaction files

Databricks reads uploaded logs/storm_transactions.log.
```

## Validation Performed

Static Python compilation was run successfully:

```bash
python3 -m compileall -q producers topology cassandra_store databricks
```

Result: no syntax errors.

## Remaining Items That Require Your Machine/Docker Runtime

These need to be validated locally because this review environment does not run your Docker stack:

1. Pull and start all Docker images.
2. Confirm the `probablyfine/flume:latest` image contains the required Kafka source dependencies.
3. Confirm Cassandra startup time on your machine; Cassandra can take longer than Kafka.
4. Run live end-to-end smoke test with producers sending messages.

## Recommended Run Order

```bash
docker compose down -v
docker compose up -d

docker exec -u root -it storm-nimbus apt-get update
docker exec -u root -it storm-nimbus apt-get install -y python3-pip
docker exec -u root -it storm-nimbus pip3 install -r /topology/requirements.txt

docker exec -it kafka kafka-topics --create \
  --topic transactions \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists

docker exec -it storm-nimbus python3 /topology/fraud_topology.py
```

Then run producers from host terminals:

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
python producers\atm_producer.py
```

Second terminal:

```bash
.venv\Scripts\activate
python producers\online_producer.py
```
