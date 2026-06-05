# Flume

Flume consumes the Kafka topic `transactions` using consumer group `flume-fraud-group` and writes raw transaction JSON lines to `logs/flume/`.

This is a parallel sink for raw ingestion auditing. The fraud-enriched records are created by the Storm-style runner in `logs/storm_transactions.log` and Cassandra.
