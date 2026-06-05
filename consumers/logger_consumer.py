import json
import sys
from pathlib import Path
from kafka import KafkaConsumer

sys.stdout.reconfigure(encoding='utf-8')

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "transactions"
GROUP_ID = "logger-group"
LOG_FILE = Path(__file__).resolve().parent.parent / "transactions.log"

def main():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BROKER,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8"))
    )

    print(f"Logger Consumer started on group '{GROUP_ID}'...")

    with open(LOG_FILE, "a", encoding="utf-8") as log_file:
        for message in consumer:
            transaction = message.value
            log_file.write(json.dumps(transaction) + "\n")
            log_file.flush()
            print(f"Logged: {transaction}")

if __name__ == "__main__":
    main()
