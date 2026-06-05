# Fraud Detection Big Data Pipeline

This repository is a compact Big Data fraud-detection pipeline that connects:

- Python transaction producers
- Apache Kafka
- Apache Storm-style processing components
- Apache Flume
- Apache Cassandra
- Databricks batch analysis

The project is designed for local Docker-based execution. The topology runner uses Storm-style `pystorm` spout/bolt classes in a manual runner instead of submitting a packaged Storm topology. This keeps the coursework/demo environment simple while preserving the spout/bolt processing structure.

---

## 1. Project Structure

```text
Real-Time-Fraud-Detection-System/
├── docker-compose.yml              # Kafka, Zookeeper, Cassandra, Storm, Flume services
├── .env.example                    # Configurable environment variables
├── .gitignore                      # Ignores generated logs, venvs, pycache, local secrets
├── requirements.txt                # Python dependencies for local usage
├── cassandra_schema.cql            # Cassandra schema reference
├── producers/
│   ├── atm_producer.py             # Sends ATM transactions to Kafka
│   └── online_producer.py          # Sends online transactions to Kafka
├── topology/
│   ├── kafka_spout.py              # Reads transactions from Kafka
│   ├── fraud_bolt.py               # Applies fraud rules
│   ├── alert_bolt.py               # Prints fraud alerts
│   ├── logger_bolt.py              # Writes enriched JSON-lines logs
│   ├── fraud_topology.py           # Manual Storm-style pipeline runner
│   └── requirements.txt            # Container/topology dependencies
├── cassandra_store/
│   └── cassandra_bolt.py           # Writes enriched results to Cassandra
├── flume/
│   ├── flume.conf                  # Kafka source -> file_roll sink
│   └── README.md
├── databricks/
│   ├── fraud_analysis_notebook.py  # Databricks analysis notebook
│   └── README.md
└── logs/
    ├── storm_transactions.log      # Generated at runtime
    └── flume/                      # Generated raw Flume output
```

---

## 2. Architecture and Data Flow

```text
ATM Producer  ─┐
               ├──> Kafka topic: transactions ──┬──> Storm-style runner
Online Producer┘                                 │       ├── FraudDetectionBolt
                                                 │       ├── AlertBolt
                                                 │       ├── LoggerBolt -> logs/storm_transactions.log
                                                 │       └── CassandraBolt -> Cassandra fraud_detection_db.transactions_log
                                                 │
                                                 └──> Flume -> logs/flume/* raw Kafka audit files

Databricks reads uploaded logs/storm_transactions.log for batch analysis.
```

### Main Integration Contracts

| Component | Input | Output |
|---|---|---|
| `atm_producer.py` | Generated ATM transactions | Kafka topic `transactions` |
| `online_producer.py` | Generated online transactions | Kafka topic `transactions` |
| `KafkaTransactionSpout` | Kafka topic `transactions` | Transaction dictionary |
| `FraudDetectionBolt` | Transaction dictionary | `is_fraud`, `reason` |
| `AlertBolt` | Fraud transaction + reason | Console alert |
| `LoggerBolt` | Enriched transaction | `logs/storm_transactions.log` JSON lines |
| `CassandraBolt` | Enriched transaction | Cassandra table `transactions_log` |
| Flume | Kafka topic `transactions` | Raw rolling files under `logs/flume/` |
| Databricks | Uploaded `storm_transactions.log` | Fraud summaries and fraud-only details |

---

## 3. Shared Schema

Kafka producer messages:

```json
{
  "source": "ATM",
  "user_id": "1",
  "amount": 1200.0,
  "country": "Egypt"
}
```

Fraud-enriched records written by `LoggerBolt` and `CassandraBolt` add:

```json
{
  "event_time": "2026-05-09T20:00:00+00:00",
  "seq": 1,
  "is_fraud": true,
  "reason": "amount 1200.0 > 1000.0"
}
```

Cassandra table:

```sql
CREATE TABLE IF NOT EXISTS fraud_detection_db.transactions_log (
  transaction_id uuid PRIMARY KEY,
  user_id        text,
  source         text,
  amount         double,
  country        text,
  event_time     timestamp,
  is_fraud       boolean,
  reason         text
);
```

---

## 4. Required Services and Ports

| Service | Container | Port |
|---|---|---|
| Zookeeper | `zookeeper` | `2181` |
| Kafka | `kafka` | `9092` host / `29092` internal |
| Cassandra | `cassandra` | `9042` |
| Storm Nimbus | `storm-nimbus` | `6627` |
| Storm UI | `storm-ui` | `8080` |
| Flume | `flume` | no exposed port |

---

## 5. Configuration

Create `.env` from `.env.example` if you want local overrides. The Docker Compose file already sets the important internal values for the containers.

Important variables:

| Variable | Default | Purpose |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` for host, `kafka:29092` in containers | Kafka connection string |
| `KAFKA_TOPIC` | `transactions` | Shared Kafka topic |
| `KAFKA_STORM_GROUP_ID` | `storm-fraud-group` | Storm consumer group |
| `CASSANDRA_HOSTS` | `localhost` for host, `cassandra` in containers | Cassandra contact points |
| `CASSANDRA_PORT` | `9042` | Cassandra CQL port |
| `CASSANDRA_KEYSPACE` | `fraud_detection_db` | Cassandra keyspace |
| `CASSANDRA_TABLE` | `transactions_log` | Cassandra table |
| `FRAUD_AMOUNT_THRESHOLD` | `1000` | Fraud rule threshold |
| `ALLOWED_COUNTRIES` | `Egypt,USA,Germany` | Fraud country allow-list |
| `CASSANDRA_CONNECT_RETRIES` | `12` | Cassandra connection retry count |
| `CASSANDRA_CONNECT_RETRY_DELAY` | `5` | Delay between Cassandra retries in seconds |

---

## 6. Run Order

Run these commands from the project root.

### Step 1 — Start infrastructure

```bash
docker compose down -v
docker compose up -d
```

### Step 2 — Install Python packages inside `storm-nimbus`

```bash
docker exec -u root -it storm-nimbus apt-get update
docker exec -u root -it storm-nimbus apt-get install -y python3-pip
docker exec -u root -it storm-nimbus pip3 install -r /topology/requirements.txt
```

### Step 3 — Create Kafka topic

Kafka auto-topic creation is enabled, but creating it explicitly is cleaner:

```bash
docker exec -it kafka kafka-topics --create \
  --topic transactions \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1 \
  --if-not-exists
```

### Step 4 — Run the Storm-style fraud engine

```bash
docker exec -it storm-nimbus python3 /topology/fraud_topology.py
```

### Step 5 — Run producers from the host in two terminals

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS/Linux
# source .venv/bin/activate

pip install -r requirements.txt
python producers/atm_producer.py
```

Second terminal:

```bash
.venv\Scripts\activate
python producers/online_producer.py
```

---

## 7. Validation Commands

### Kafka topics

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### Kafka messages

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic transactions \
  --from-beginning \
  --max-messages 5
```

### Storm-style processing log

```bash
cat logs/storm_transactions.log
```

On Windows PowerShell:

```powershell
Get-Content .\logs\storm_transactions.log -Tail 20
```

### Cassandra writes

```bash
docker exec -it cassandra cqlsh -e "
SELECT user_id, source, amount, country, is_fraud, reason
FROM fraud_detection_db.transactions_log
LIMIT 10;"
```

### Flume output

```bash
ls logs/flume
```

On Windows PowerShell:

```powershell
Get-ChildItem .\logs\flume
```

### Databricks

1. Upload `logs/storm_transactions.log` to `/FileStore/fraud/storm_transactions.log`.
2. Import `databricks/fraud_analysis_notebook.py`.
3. Run the notebook.

---

## 8. Troubleshooting

### `ModuleNotFoundError: cassandra_store`

Run the topology inside the Compose container using:

```bash
docker exec -it storm-nimbus python3 /topology/fraud_topology.py
```

The Compose file mounts `./cassandra_store` into `/cassandra_store` for this import path.

### Cassandra unavailable

Check Cassandra health:

```bash
docker logs cassandra --tail 100
docker exec -it cassandra cqlsh -e "DESCRIBE KEYSPACES"
```

### No Kafka messages

Make sure producers are running from the host and using `localhost:9092`. The containerized topology uses `kafka:29092`.

### Empty `logs/storm_transactions.log`

Start the fraud engine before producers, or keep it running while producers send records.

### Flume output missing

Check the Flume container logs:

```bash
docker logs flume --tail 100
```

---

## 9. Notes

- `logs/`, `logs/flume/`, virtual environments, and Python cache folders are generated artifacts and are ignored by Git.
- Flume stores raw Kafka events. The Storm-style runner stores fraud-enriched records.
- Databricks should read `storm_transactions.log` for fraud summaries, not raw Flume files, unless you extend the producers to include fraud fields.




## Team Members

- Rawan Osama Nageeb
- Rodina Sabry Mostafa
- Youssef Tarek Mohamed