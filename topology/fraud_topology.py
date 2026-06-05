"""
fraud_topology.py
=================
Manual Fraud Detection Pipeline using Storm-style spout/bolt classes.

This runner is intentionally simple for a coursework/local Docker setup:
Kafka -> FraudDetectionBolt -> AlertBolt + LoggerBolt + CassandraBolt
"""

import collections
import collections.abc
import os
import signal
import sys
import time

if sys.platform == "win32" and not hasattr(signal, "SIGUSR1"):
    signal.SIGUSR1 = 10

# Compatibility shims for older dependencies used by pystorm/streamparse.
collections.Iterable = collections.abc.Iterable
collections.Mapping = collections.abc.Mapping
collections.MutableMapping = collections.abc.MutableMapping

# Make both /topology and project-level packages such as /cassandra_store importable
# when the script is executed inside the storm-nimbus container.
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
for path in (CURRENT_DIR, PROJECT_ROOT, "/"):
    if path not in sys.path:
        sys.path.append(path)

import thriftpy2  # noqa: E402

sys.modules["thriftpy"] = thriftpy2

from alert_bolt import AlertBolt  # noqa: E402
from cassandra_store.cassandra_bolt import CassandraBolt  # noqa: E402
from fraud_bolt import FraudDetectionBolt  # noqa: E402
from kafka_spout import KafkaTransactionSpout  # noqa: E402
from logger_bolt import LoggerBolt  # noqa: E402


class MockTup:
    """Minimal tuple object used to call pystorm-style bolts in manual mode."""

    def __init__(self, values):
        self.values = values


def main():
    print("Starting Manual Fraud Detection Engine...")

    spout = KafkaTransactionSpout()
    fraud_bolt = FraudDetectionBolt()
    alert_bolt = AlertBolt()
    logger_bolt = LoggerBolt()
    cassandra_bolt = CassandraBolt()

    print("Connecting pipeline components...")
    spout.initialize(None, None)
    fraud_bolt.initialize(None, None)
    alert_bolt.initialize(None, None)
    logger_bolt.initialize(None, None)
    cassandra_bolt.initialize(None, None)

    print("System ready. Waiting for transactions...")

    try:
        while True:
            txn_data = spout.next_tuple()
            if not txn_data:
                time.sleep(0.2)
                continue

            is_fraud, reason = fraud_bolt._check_fraud(txn_data)
            fraud_bolt.process(MockTup([txn_data]))

            if is_fraud:
                alert_bolt.process(MockTup([txn_data, reason]))

            logger_bolt.process(MockTup([txn_data, is_fraud, reason]))
            cassandra_bolt.process(MockTup([txn_data, is_fraud, reason]))
    except KeyboardInterrupt:
        print("Stopping fraud detection engine...")
    finally:
        for component in (spout, logger_bolt, cassandra_bolt):
            cleanup = getattr(component, "cleanup", None)
            if callable(cleanup):
                cleanup()


if __name__ == "__main__":
    main()
