import time
import random
import json
import sys
from kafka import KafkaProducer

sys.stdout.reconfigure(encoding='utf-8')

KAFKA_BROKER = "localhost:9092"
TOPIC_NAME = "transactions"
COUNTRIES = ["Egypt", "USA", "Germany"]

def get_producer():
    while True:
        try:
            print(f"Connecting to Kafka at {KAFKA_BROKER}...")
            return KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda value: json.dumps(value).encode("utf-8")
            )
        except Exception as e:
            print(f"Error connecting to Kafka: {e}. Retrying in 5 seconds...")
            time.sleep(5)

def main():
    producer = get_producer()
    if not producer:
        return

    print("ATM Producer started. Sending transactions...")

    while True:
        transaction = {
            "source": "ATM",
            "user_id": random.randint(1, 5),
            "amount": random.randint(10, 2000),
            "country": random.choice(COUNTRIES)
        }

        producer.send(TOPIC_NAME, transaction)
        producer.flush()
        print(f"Sent: {transaction}")

        time.sleep(1)

if __name__ == "__main__":
    main()
