# Databricks notebook source
# Import this file into Databricks as a Python notebook.
# Expected input: JSON-lines file created by topology/logger_bolt.py.

from pyspark.sql import functions as F

DEFAULT_INPUT_PATH = "/FileStore/fraud/storm_transactions.log"

try:
    dbutils.widgets.text("input_path", DEFAULT_INPUT_PATH)
    INPUT_PATH = dbutils.widgets.get("input_path") or DEFAULT_INPUT_PATH
except NameError:
    INPUT_PATH = DEFAULT_INPUT_PATH

raw_df = spark.read.json(INPUT_PATH)

required_columns = ["source", "amount", "country", "is_fraud", "reason", "event_time", "user_id"]
for column_name in required_columns:
    if column_name not in raw_df.columns:
        raw_df = raw_df.withColumn(column_name, F.lit(None))

typed_df = (
    raw_df
    .withColumn("amount", F.col("amount").cast("double"))
    .withColumn("is_fraud", F.coalesce(F.col("is_fraud").cast("boolean"), F.lit(False)))
    .withColumn("event_timestamp", F.to_timestamp("event_time"))
)

summary_df = (
    typed_df.groupBy("source")
    .agg(
        F.count("*").alias("transactions"),
        F.sum(F.col("is_fraud").cast("int")).alias("fraud_transactions"),
        F.round(F.avg("amount"), 2).alias("avg_amount"),
        F.max("amount").alias("max_amount"),
    )
    .orderBy("source")
)

display(summary_df)

fraud_only_df = typed_df.filter(F.col("is_fraud") == True)
display(fraud_only_df.orderBy(F.desc("amount")))
