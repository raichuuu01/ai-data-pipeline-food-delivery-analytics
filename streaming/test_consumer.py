import os
import json

from pathlib import Path
from dotenv import load_dotenv
from confluent_kafka import Consumer

load_dotenv(Path(__file__).parent / ".env")

consumer = Consumer({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS"
    ),
    "broker.address.family": "v4",
    "group.id": "zomato-test-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["zomato_orders"])

count = 0

try:
    while count < 5:

        msg = consumer.poll(10)

        if msg is None:
            print("No message received")
            break

        if msg.error():
            print("Error:", msg.error())
            continue

        event = json.loads(msg.value().decode("utf-8"))

        print("\nTopic:", msg.topic())
        print("Partition:", msg.partition())
        print("Offset:", msg.offset())
        print("Event:", json.dumps(event, indent=2))

        count += 1

finally:
    consumer.close()

print("\nTotal messages received:", count)