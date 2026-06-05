import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone

from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy

logger = logging.getLogger(__name__)

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _safe_identifier(value, default):
    identifier = (value or default).strip()
    if not _IDENTIFIER_RE.match(identifier):
        raise ValueError(f"Invalid Cassandra identifier: {identifier!r}")
    return identifier


class CassandraBolt:
    """Stores enriched fraud-detection results into Cassandra."""

    def initialize(self, conf, context):
        hosts = [h.strip() for h in os.getenv("CASSANDRA_HOSTS", "cassandra").split(",") if h.strip()]
        port = int(os.getenv("CASSANDRA_PORT", "9042"))
        self.keyspace = _safe_identifier(os.getenv("CASSANDRA_KEYSPACE"), "fraud_detection_db")
        self.table = _safe_identifier(os.getenv("CASSANDRA_TABLE"), "transactions_log")
        self.session = None
        self.cluster = None

        retries = int(os.getenv("CASSANDRA_CONNECT_RETRIES", "12"))
        delay_seconds = float(os.getenv("CASSANDRA_CONNECT_RETRY_DELAY", "5"))

        for attempt in range(1, retries + 1):
            try:
                self.cluster = Cluster(
                    hosts,
                    port=port,
                    load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1"),
                )
                self.session = self.cluster.connect()
                self._ensure_schema()
                self.session.set_keyspace(self.keyspace)
                self.insert_stmt = self.session.prepare(
                    f"INSERT INTO {self.table} "
                    "(transaction_id, user_id, source, amount, country, event_time, is_fraud, reason) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                )
                logger.info("Connected to Cassandra at %s:%s", hosts, port)
                break
            except Exception as exc:
                logger.warning(
                    "Cassandra connection attempt %s/%s failed: %s",
                    attempt,
                    retries,
                    exc,
                )
                self.session = None
                if self.cluster:
                    self.cluster.shutdown()
                    self.cluster = None
                if attempt < retries:
                    time.sleep(delay_seconds)

        if self.session is None:
            logger.warning("Cassandra unavailable after retries; running without persistence.")

    def _ensure_schema(self):
        self.session.execute(
            f"""
            CREATE KEYSPACE IF NOT EXISTS {self.keyspace}
            WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
            """
        )
        self.session.set_keyspace(self.keyspace)
        self.session.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {self.table} (
                transaction_id uuid PRIMARY KEY,
                user_id text,
                source text,
                amount double,
                country text,
                event_time timestamp,
                is_fraud boolean,
                reason text
            )
            """
        )

    def process(self, tup):
        if self.session is None:
            logger.debug("Cassandra session not available, skipping write.")
            return

        data = tup.values[0]
        is_fraud = bool(tup.values[1])
        reason = tup.values[2] if len(tup.values) > 2 else None

        try:
            self.session.execute(
                self.insert_stmt,
                (
                    uuid.uuid4(),
                    str(data.get("user_id", "N/A")),
                    str(data.get("source", "unknown")),
                    float(data.get("amount", 0.0) or 0.0),
                    str(data.get("country", "unknown")),
                    datetime.now(timezone.utc),
                    is_fraud,
                    reason,
                ),
            )
        except Exception as exc:
            logger.error("Error writing to Cassandra: %s", exc)

    def cleanup(self):
        if getattr(self, "cluster", None):
            # Give in-flight async driver work a brief chance to flush before shutdown.
            time.sleep(0.1)
            self.cluster.shutdown()
