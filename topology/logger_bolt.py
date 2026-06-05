"""Logger bolt for all enriched transactions."""

import datetime
import json
import os
from pathlib import Path
from pystorm.bolt import Bolt

LOG_FILE = os.getenv(
    "STORM_LOG_FILE",
    os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "logs", "storm_transactions.log"),
)


class LoggerBolt(Bolt):
    outputs = []

    def initialize(self, conf, ctx):
        Path(os.path.dirname(LOG_FILE)).mkdir(parents=True, exist_ok=True)
        self.log_file = open(LOG_FILE, "a", buffering=1, encoding="utf-8")
        self.count = 0
        print(f"[LoggerBolt] Writing to {LOG_FILE}")

    def process(self, tup):
        transaction, is_fraud, reason = tup.values
        self.count += 1

        record = {
            "event_time": datetime.datetime.now(datetime.timezone.utc).isoformat(),
            "seq": self.count,
            "is_fraud": bool(is_fraud),
            "reason": reason,
            **transaction,
        }
        self.log_file.write(json.dumps(record, ensure_ascii=False) + "\n")

        status = "FRAUD" if is_fraud else "OK"
        print(f"[LoggerBolt] {status} | #{self.count} | {transaction}")

    def cleanup(self):
        if getattr(self, "log_file", None):
            self.log_file.close()
