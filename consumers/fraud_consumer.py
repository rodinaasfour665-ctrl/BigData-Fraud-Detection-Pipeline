import json
import sys
from kafka import KafkaConsumer

sys.stdout.reconfigure(encoding='utf-8')

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "transactions"
GROUP_ID = "fraud-group"

def main():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BROKER,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8"))
    )

    print(f"Fraud Detection Consumer started on group '{GROUP_ID}'...")
    
    for message in consumer:
        transaction = message.value
        if transaction["amount"] > 1000:
            print(f"🚨 FRAUD ALERT: {transaction}")

if __name__ == "__main__":
    main()
