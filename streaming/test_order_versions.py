import os
import sys
import json
import snowflake.connector

from datetime import datetime, timedelta
from pathlib import Path
from dotenv import load_dotenv
from confluent_kafka import Producer
from validator import validate_record

load_dotenv(Path(__file__).parent / ".env")

TEST_ORDER_ID = 10000001

STATUSES = {
    1: "Pending",
    2: "Confirmed",
    3: "Delivered"
}

if len(sys.argv) != 2 or sys.argv[1] not in ("1", "2", "3"):
    raise ValueError(
        "Usage: python test_order_versions.py 1|2|3"
    )

version = int(sys.argv[1])

conn = snowflake.connector.connect(
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
    database=os.getenv("SNOWFLAKE_DATABASE"),
    schema=os.getenv("SNOWFLAKE_SCHEMA"),
    role=os.getenv("SNOWFLAKE_ROLE")
)

cursor = conn.cursor(snowflake.connector.DictCursor)

try:
    # Ensure test ID does not belong to a historical order
    cursor.execute("""
        SELECT COUNT(*) AS TOTAL
        FROM ZOMATO.RAW.V_ORDERS_REPLAY
        WHERE order_id = %s
    """, (TEST_ORDER_ID,))

    if cursor.fetchone()["TOTAL"] > 0:
        raise RuntimeError("Test order ID already exists in batch")

    # Retrieve a valid historical order as a template
    cursor.execute("""
        SELECT *
        FROM ZOMATO.RAW.V_ORDERS_REPLAY
        WHERE order_status = 'Delivered'
          AND order_id IS NOT NULL
          AND order_timestamp IS NOT NULL
        ORDER BY order_timestamp, order_id
        LIMIT 1
    """)

    record = cursor.fetchone()

    if record is None:
        raise RuntimeError("No template order found")

finally:
    cursor.close()
    conn.close()


# Fixed timestamp ensures consistent events across retries
order_time = datetime(2026, 12, 16, 10, 0, 0)

record["ORDER_ID"] = TEST_ORDER_ID
record["ORDER_TIMESTAMP"] = order_time
record["ORDER_DATE"] = order_time.date()
record["ORDER_STATUS"] = STATUSES[version]

# Remove delivery details until the order is delivered
if version != 3:
    record["CUSTOMER_RATING"] = None
    record["DELIVERY_TIME_MIN"] = None


# Validate order before publishing
valid, result = validate_record("orders", record)

if not valid:
    raise ValueError(result)


event_time = order_time + timedelta(
    minutes=(version - 1) * 30
)

event = {
    "event_id": f"orders:{TEST_ORDER_ID}:{version}",
    "event_type": "orders",
    "event_time": event_time.isoformat(),
    "schema_version": 1,
    "event_version": version,
    "data": result
}


producer = Producer({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS"
    ),
    "broker.address.family": "v4",
    "enable.idempotence": True,
    "acks": "all"
})

failed = []


def delivery_report(err, msg):
    if err:
        failed.append(str(err))
        print("Delivery failed:", err)
    else:
        print("Published successfully")
        print("Topic:", msg.topic())
        print("Partition:", msg.partition())
        print("Offset:", msg.offset())


producer.produce(
    topic="zomato_orders",
    key=str(TEST_ORDER_ID),
    value=json.dumps(event, default=str),
    callback=delivery_report
)

remaining = producer.flush(30)

if remaining or failed:
    raise RuntimeError("Message delivery failed")

print("\nTest event published")
print("Order ID:", TEST_ORDER_ID)
print("Version:", version)
print("Status:", STATUSES[version])
print("Event time:", event_time)