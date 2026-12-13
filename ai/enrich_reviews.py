import os
import json
import snowflake.connector

from ollama import Client
from dotenv import load_dotenv

load_dotenv()

MODEL = "llama3.2:3b"

SAMPLE_N = int(os.getenv("SAMPLE_N", "5"))

TOPICS = [
    "food quality",
    "delivery",
    "pricing",
    "service",
    "packaging",
    "other"
]

client = Client(
    host=os.getenv("OLLAMA_HOST", "http://localhost:11434")
)


SYSTEM_PROMPT = f"""
You classify customer reviews for a food delivery app.

For the review you are given, return:

- sentiment_label: positive, negative, or neutral
- sentiment_score: a number between -1.0 and 1.0
- topic: one of {TOPICS}
- key_issue: a short phrase of 6 words or less.
  If there is no issue, return null.

Reply only as JSON in this exact format:

{{
    "sentiment_label": "<sentiment_label>",
    "sentiment_score": <sentiment_score>,
    "topic": "<topic>",
    "key_issue": "<key_issue>"
}}
"""


# 1. Connect to Snowflake

def get_connection():

    return snowflake.connector.connect(
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA"),
        role="DBT_ROLE"
    )


# 2. Create AI schema and output table

def create_output_table(cursor):

    cursor.execute("CREATE SCHEMA IF NOT EXISTS ZOMATO.AI")

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS ZOMATO.AI.REVIEW_ENRICHED (
            REVIEW_ID STRING,
            SENTIMENT_LABEL STRING,
            SENTIMENT_SCORE FLOAT,
            TOPIC STRING,
            KEY_ISSUE STRING,
            MODEL STRING,
            ENRICHED_AT TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
        )
    """)


# 3. Fetch previously unenriched reviews

def get_reviews_to_enrich(cursor):

    cursor.execute(f"""
        SELECT r.REVIEW_ID, r.COMMENT
        FROM ZOMATO.RAW.REVIEWS r
        WHERE NOT EXISTS (
            SELECT 1
            FROM ZOMATO.AI.REVIEW_ENRICHED e
            WHERE e.REVIEW_ID = r.REVIEW_ID
        )
        AND r.REVIEW_ID IS NOT NULL
        AND r.COMMENT IS NOT NULL
        AND TRIM(r.COMMENT) != ''
        LIMIT {SAMPLE_N}
    """)

    return cursor.fetchall()


# 4. Classify reviews using Ollama

def classify_review(comment):

    response = client.chat(
        model=MODEL,
        format="json",
        options={"temperature": 0},
        messages=[
            {
                "role": "system",
                "content": SYSTEM_PROMPT
            },
            {
                "role": "user",
                "content": comment
            }
        ]
    )

    answer = response.message.content

    labels = json.loads(answer)

    # Validate generated labels

    if labels["sentiment_label"] not in [
        "positive", "negative", "neutral"
    ]:
        raise ValueError("Invalid sentiment label")

    if not -1 <= float(labels["sentiment_score"]) <= 1:
        raise ValueError("Invalid sentiment score")

    if labels["topic"] not in TOPICS:
        raise ValueError("Invalid topic")

    return labels


# 5. Save enriched reviews in Snowflake

def save_results(cursor, results):

    if not results:
        return

    print(f"Saving {len(results)} enriched reviews...")

    cursor.executemany(
        """
        INSERT INTO ZOMATO.AI.REVIEW_ENRICHED
        (
            review_id,
            sentiment_label,
            sentiment_score,
            topic,
            key_issue,
            model
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        results
    )


# 6. Main execution

def main():

    conn = get_connection()
    cursor = conn.cursor()

    try:

        create_output_table(cursor)

        reviews = get_reviews_to_enrich(cursor)

        if len(reviews) == 0:

            print("No new reviews to enrich.")
            return

        print(f"Enriching {len(reviews)} reviews...")

        results = []

        for review_id, comment in reviews:

            print(f"\nClassifying review {review_id}")
            print(comment)

            try:

                labels = classify_review(comment)

                print(labels)

                results.append((
                    review_id,
                    labels["sentiment_label"],
                    float(labels["sentiment_score"]),
                    labels["topic"],
                    labels["key_issue"],
                    MODEL
                ))

            except Exception as e:

                print(f"Error classifying review {review_id}: {e}")

        # Mark Airflow task as failed if all reviews fail

        if not results:

            raise RuntimeError(
                "All review classifications failed."
            )

        save_results(cursor, results)

        conn.commit()

        print(f"\nSaved {len(results)} enriched reviews.")
        print(f"Failed reviews: {len(reviews) - len(results)}")

    finally:

        cursor.close()
        conn.close()


if __name__ == "__main__":
    main()