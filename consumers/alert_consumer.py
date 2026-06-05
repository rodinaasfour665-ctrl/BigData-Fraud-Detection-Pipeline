import json
import sys
from kafka import KafkaConsumer

sys.stdout.reconfigure(encoding='utf-8')

KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'transactions'
GROUP_ID = 'alert-group'

def main():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BROKER,
        group_id=GROUP_ID,
        auto_offset_reset='latest',
        value_deserializer=lambda v: json.loads(v.decode('utf-8'))
    )

    print(f"Alert Simulation Consumer started on group '{GROUP_ID}'...")
    
    for _ in consumer:
        print("Sending SMS/Email notification...")

if __name__ == "__main__":
    main()
