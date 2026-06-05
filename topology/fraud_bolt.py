import os
import sys
from pystorm.bolt import Bolt

FRAUD_AMOUNT_THRESHOLD = float(os.getenv("FRAUD_AMOUNT_THRESHOLD", "1000"))
ALLOWED_COUNTRIES = {
    country.strip()
    for country in os.getenv("ALLOWED_COUNTRIES", "Egypt,USA,Germany").split(",")
    if country.strip()
}


class FraudDetectionBolt(Bolt):
    """Detects suspicious transactions and emits two streams:
    - fraud: only fraudulent transactions
    - all: every transaction with fraud flag and reason
    """

    def initialize(self, conf, context):
        self.total_count = 0
        print("\n" + "=" * 50)
        print("APACHE STORM: FRAUD DETECTION BOLT INITIALIZED")
        print(f"Threshold: amount > {FRAUD_AMOUNT_THRESHOLD}; allowed countries: {sorted(ALLOWED_COUNTRIES)}")
        print("=" * 50 + "\n")

    def _check_fraud(self, txn):
        amount = float(txn.get("amount", 0) or 0)
        country = txn.get("country", "unknown")

        reasons = []
        if amount > FRAUD_AMOUNT_THRESHOLD:
            reasons.append(f"amount {amount} > {FRAUD_AMOUNT_THRESHOLD}")
        if country not in ALLOWED_COUNTRIES:
            reasons.append(f"unknown country: {country}")

        if reasons:
            return True, " | ".join(reasons)
        return False, "ok"

    def process(self, tup):
        transaction = tup.values[0]
        self.total_count += 1
        is_fraud, reason = self._check_fraud(transaction)

        icon = "[FRAUD]" if is_fraud else "[SAFE]"
        sys.stdout.write(
            f"{icon} | ID: {transaction.get('user_id')} | "
            f"Amt: {transaction.get('amount')} | {reason}\n"
        )
        sys.stdout.flush()

        if is_fraud:
            self.emit([transaction, reason], stream="fraud", anchors=[])

        self.emit([transaction, is_fraud, reason], stream="all", anchors=[])

    def declare_output_fields(self):
        return {
            "fraud": ["transaction", "reason"],
            "all": ["transaction", "is_fraud", "reason"],
        }
