# Databricks

Use `fraud_analysis_notebook.py` for batch analysis of the fraud-enriched JSON-lines file produced by `topology/logger_bolt.py`.

Recommended input:

```text
/FileStore/fraud/storm_transactions.log
```

Steps:

1. Run the local pipeline until `logs/storm_transactions.log` contains records.
2. Upload `logs/storm_transactions.log` to DBFS/FileStore.
3. Import `fraud_analysis_notebook.py` into Databricks.
4. Set the notebook widget `input_path` if your uploaded path is different.
5. Run the notebook to see per-source transaction counts, fraud counts, and fraud-only details.

Flume output under `logs/flume/` contains raw Kafka records before fraud enrichment, so it will not include `is_fraud` or `reason` unless the producer adds those fields.
