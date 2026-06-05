# Fraud Detection Project - Setup Instructions

This setup uses Docker for Kafka, Zookeeper, Cassandra, Storm, and Flume. Python producers run from the host machine.

---

## Prerequisites

- Docker Desktop
- Python 3.10+
- Git Bash, PowerShell, or a terminal that can run Docker commands

---

## Step 1 — Start Docker Services

From the project root:

```bash
docker compose down -v
docker compose up -d
```

Check containers:

```bash
docker ps
```

Expected containers:

- `zookeeper`
- `kafka`
- `cassandra`
- `storm-nimbus`
- `storm-supervisor`
- `storm-ui`
- `flume`

---

## Step 2 — Install Topology Dependencies in Storm Nimbus

```bash
docker exec -u root -it storm-nimbus apt-get update
docker exec -u root -it storm-nimbus apt-get install -y python3-pip
docker exec -u root -it storm-nimbus pip3 install -r /topology/requirements.txt
```

---

## Step 3 — Create Kafka Topic

```bash
docker exec -it kafka kafka-topics --create \
  --topic transactions \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
```

Validate:

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

---

## Step 4 — Validate Cassandra

The Cassandra bolt can create the keyspace/table automatically when the topology starts. You can also apply the schema manually:

```bash
docker cp cassandra_schema.cql cassandra:/tmp/cassandra_schema.cql
docker exec -it cassandra cqlsh -f /tmp/cassandra_schema.cql
```

Validate:

```bash
docker exec -it cassandra cqlsh -e "DESCRIBE TABLE fraud_detection_db.transactions_log;"
```

---

## Step 5 — Run Fraud Detection Engine

Run this in a terminal and keep it open:

```bash
docker exec -it storm-nimbus python3 /topology/fraud_topology.py
```

---

## Step 6 — Run Producers

Create a host virtual environment:

```bash
python -m venv .venv
```

Windows PowerShell:

```powershell
.\.venv\Scripts\activate
pip install -r requirements.txt
python .\producers\atm_producer.py
```

Second terminal:

```powershell
.\.venv\Scripts\activate
python .\producers\online_producer.py
```

macOS/Linux:

```bash
source .venv/bin/activate
pip install -r requirements.txt
python producers/atm_producer.py
```

Second terminal:

```bash
source .venv/bin/activate
python producers/online_producer.py
```

---

## Architecture

```text
ATM Producer / Online Producer
       |
       v
Kafka topic: transactions
       |
       +--> KafkaTransactionSpout
       |        |
       |        v
       |    FraudDetectionBolt
       |        |
       |        +--> AlertBolt
       |        +--> LoggerBolt -> logs/storm_transactions.log
       |        +--> CassandraBolt -> fraud_detection_db.transactions_log
       |
       +--> Flume -> logs/flume/* raw Kafka files
```

---

## Validation

### Read Storm log

```bash
cat logs/storm_transactions.log
```

PowerShell:

```powershell
Get-Content .\logs\storm_transactions.log -Tail 20
```

### Query Cassandra

```bash
docker exec -it cassandra cqlsh -e "
SELECT user_id, source, amount, country, is_fraud, reason
FROM fraud_detection_db.transactions_log
LIMIT 10;"
```

### Check Flume

```bash
docker logs flume --tail 100
ls logs/flume
```

PowerShell:

```powershell
Get-ChildItem .\logs\flume
```

### Open Storm UI

```text
http://localhost:8080
```

---

## Databricks

1. Upload `logs/storm_transactions.log` to DBFS path `/FileStore/fraud/storm_transactions.log`.
2. Import `databricks/fraud_analysis_notebook.py`.
3. Run the notebook.

---

## Important Fixes in This Version

- Added missing Cassandra service to `docker-compose.yml`.
- Mounted `cassandra_store/` into the Storm container so `CassandraBolt` can be imported.
- Unified schema around `country` instead of mixing `country` and `location`.
- Added environment-variable based config for Kafka, Cassandra, and fraud rules.
- Updated Cassandra schema to include `source`, `country`, `event_time`, and `reason`.
- Added Flume command so the agent starts with `flume/flume.conf`.
- Removed generated runtime logs and virtual environments from the corrected package.
