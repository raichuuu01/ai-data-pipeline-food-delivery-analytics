import os
import snowflake.connector
from dotenv import load_dotenv
from confluent_kafka.admin import AdminClient

load_dotenv()

# Test Snowflake connection
conn = snowflake.connector.connect(
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
    database=os.getenv("SNOWFLAKE_DATABASE"),
    schema=os.getenv("SNOWFLAKE_SCHEMA"),
    role=os.getenv("SNOWFLAKE_ROLE")
)

try:
    cursor = conn.cursor()

    cursor.execute("""
        SELECT order_id, order_timestamp
        FROM ZOMATO.RAW.V_ORDERS_REPLAY
        LIMIT 5
    """)

    print("Snowflake connected successfully!")

    for row in cursor:
        print(row)

finally:
    conn.close()

# Test Kafka connection
admin = AdminClient({
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS"
    )
})

metadata = admin.list_topics(timeout=10)

print("\nKafka connected successfully!")

for topic in metadata.topics:
    print(topic)