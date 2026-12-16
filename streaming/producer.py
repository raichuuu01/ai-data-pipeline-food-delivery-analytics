import os
import json
import time
import snowflake.connector

from datetime import datetime, timedelta
from pathlib import Path
from dotenv import load_dotenv
from confluent_kafka import Producer
from validator import validate_record

load_dotenv(Path(__file__).parent / ".env")

conn = snowflake.connector.connect(
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
    database=os.getenv("SNOWFLAKE_DATABASE"),
    schema=os.getenv("SNOWFLAKE_SCHEMA"),
    role=os.getenv("SNOWFLAKE_ROLE")
)

producer = Producer({
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
    "broker.address.family": "v4",
    "enable.idempotence": True,
    "acks": "all"
})

LIMIT = int(os.getenv("REPLAY_LIMIT", "100"))
SPEED = float(os.getenv("REPLAY_SPEED", "3600"))

# Historical records always have version 0
EVENT_VERSION = 0

if LIMIT <= 0 or SPEED <= 0:
    raise ValueError("Replay limit and speed must be positive")

events = []
failed = []

TOPICS = {
    "orders": "zomato_orders",
    "order_items": "zomato_order_items",
    "reviews": "zomato_reviews"
}

ID_FIELDS = {
    "orders": "ORDER_ID",
    "order_items": "ORDER_ITEM_ID",
    "reviews": "REVIEW_ID"
}


def delivery_report(err, msg):
    if err:
        failed.append(str(err))
        print("Delivery failed:", err)
    else:
        print(
            "Published:", msg.topic(),
            "Partition:", msg.partition(),
            "Offset:", msg.offset()
        )


def fetch_records(query, params=None):
    cursor = conn.cursor(snowflake.connector.DictCursor)

    try:
        cursor.execute(query, params)
        return cursor.fetchall()
    finally:
        cursor.close()


# 1. Read historical orders
try:
    orders = fetch_records(f"""
        SELECT *
        FROM ZOMATO.RAW.V_ORDERS_REPLAY
        WHERE order_id IS NOT NULL
          AND order_timestamp IS NOT NULL
        ORDER BY order_timestamp, order_id
        LIMIT {LIMIT}
    """)

    if not orders:
        raise RuntimeError("No orders found")

    order_ids = [row["ORDER_ID"] for row in orders]

    placeholders = ",".join(["%s"] * len(order_ids))

    # 2. Read corresponding order items
    items = fetch_records(f"""
        SELECT *
        FROM ZOMATO.RAW.V_ORDER_ITEMS_REPLAY
        WHERE order_id IN ({placeholders})
    """, tuple(order_ids))

    # 3. Read corresponding reviews
    reviews = fetch_records(f"""
        SELECT *
        FROM ZOMATO.RAW.V_REVIEWS_REPLAY
        WHERE order_id IN ({placeholders})
    """, tuple(order_ids))

finally:
    conn.close()


print("Orders fetched:", len(orders))
print("Order items fetched:", len(items))
print("Reviews fetched:", len(reviews))


# Map each order to its timestamp
order_times = {
    row["ORDER_ID"]: row["ORDER_TIMESTAMP"]
    for row in orders
}


# 4. Prepare order events
for row in orders:
    events.append((
        row["ORDER_TIMESTAMP"],
        "orders",
        row
    ))


# 5. Prepare order item events
for row in items:
    timestamp = order_times[row["ORDER_ID"]]

    events.append((
        timestamp + timedelta(seconds=1),
        "order_items",
        row
    ))


# 6. Prepare review events
for row in reviews:
    order_time = order_times[row["ORDER_ID"]]
    review_date = row["REVIEW_DATE"]

    if review_date is not None:
        review_time = datetime.combine(
            review_date,
            datetime.min.time()
        )

        review_time = max(
            review_time,
            order_time + timedelta(hours=1)
        )
    else:
        review_time = order_time + timedelta(hours=1)

    events.append((
        review_time,
        "reviews",
        row
    ))


# 7. Sort events chronologically
events.sort(key=lambda event: event[0])

previous_time = events[0][0]

valid_count = 0
invalid_count = 0


# 8. Validate and publish events
try:
    for event_time, dataset, record in events:

        delay = (
            event_time - previous_time
        ).total_seconds() / SPEED

        time.sleep(min(max(delay, 0), 2))

        valid, result = validate_record(dataset, record)

        if valid:
            topic = TOPICS[dataset]
            valid_count += 1
        else:
            topic = "zomato_dlq"
            invalid_count += 1

        # Version-based event envelope
        event = {
            "event_id": (
                f"{dataset}:"
                f"{record[ID_FIELDS[dataset]]}:"
                f"{EVENT_VERSION}"
            ),
            "event_type": dataset,
            "event_time": event_time.isoformat(),
            "schema_version": 1,
            "event_version": EVENT_VERSION,
            "data": result
        }

        producer.produce(
            topic=topic,
            key=str(record["ORDER_ID"]),
            value=json.dumps(event, default=str),
            callback=delivery_report
        )

        producer.poll(0)

        previous_time = event_time

finally:
    remaining = producer.flush(30)


if remaining or failed:
    raise RuntimeError("Some messages failed delivery")

print("\nStreaming completed successfully!")
print("Valid events:", valid_count)
print("Invalid events:", invalid_count)
print("Event version:", EVENT_VERSION)