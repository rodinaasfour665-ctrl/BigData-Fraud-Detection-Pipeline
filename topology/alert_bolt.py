"""Alert bolt for suspicious transactions."""

import datetime
from pystorm.bolt import Bolt


class AlertBolt(Bolt):
    outputs = []

    def initialize(self, conf, ctx):
        self.alert_count = 0
        print("[AlertBolt] Ready to send fraud alerts")

    def process(self, tup):
        transaction, reason = tup.values
        self.alert_count += 1
        timestamp = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        alert_msg = (
            f"\n{'=' * 55}\n"
            f"  FRAUD ALERT #{self.alert_count} - {timestamp}\n"
            f"{'=' * 55}\n"
            f"  User    : {transaction.get('user_id', 'unknown')}\n"
            f"  Source  : {transaction.get('source', 'unknown')}\n"
            f"  Amount  : ${float(transaction.get('amount', 0) or 0):,.2f}\n"
            f"  Country : {transaction.get('country', 'unknown')}\n"
            f"  Reason  : {reason}\n"
            f"{'=' * 55}\n"
        )

        print(alert_msg, flush=True)
