"""Kafka spout used by the manual fraud topology runner."""

import json
import os
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
from streamparse import Spout

KAFKA_BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "transactions")
GROUP_ID = os.getenv("KAFKA_STORM_GROUP_ID", "storm-fraud-group")


class KafkaTransactionSpout(Spout):
    outputs = ["transaction"]

    def initialize(self, stormconf, context):
        self.consumer = None
        self._connect()

    def _connect(self):
        while True:
            try:
                self.consumer = KafkaConsumer(
                    TOPIC_NAME,
                    bootstrap_servers=KAFKA_BROKER,
                    group_id=GROUP_ID,
                    auto_offset_reset="latest",
                    enable_auto_commit=True,
                    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                    consumer_timeout_ms=1000,
                )
                self.log(f"[KafkaSpout] Connected to {KAFKA_BROKER}, topic={TOPIC_NAME}, group={GROUP_ID}")
                break
            except NoBrokersAvailable:
                self.log("[KafkaSpout] Kafka not ready yet, retrying in 5s...")
                time.sleep(5)

    def next_tuple(self):
        for message in self.consumer:
            return message.value
        return None

    def ack(self, tup_id):
        pass

    def fail(self, tup_id):
        self.log(f"[KafkaSpout] Tuple {tup_id} failed")

    def cleanup(self):
        if getattr(self, "consumer", None):
            self.consumer.close()
