import os
import re
import json
import pandas as pd
import streamlit as st
import snowflake.connector

from ollama import Client
from dotenv import load_dotenv

load_dotenv()

MODEL = "llama3.2:3b"

FORBIDDEN_WORDS = [
    "drop", "delete", "truncate", "alter",
    "update", "insert", "create", "replace",
    "grant", "revoke", "merge", "call",
    "copy", "execute", "put", "remove"
]

EXAMPLE_QUESTIONS = [
    "Top 10 cities by GMV",
    "Which cuisine has the most orders?",
    "Average delivery time by city, worst first",
    "Cancel rate by payment method",
    "Top 5 restaurants by revenue in Chennai",
    "Average customer rating by city"
]

client = Client(host="http://localhost:11434")


SCHEMA = """
Tables available in Snowflake:

FCT_ORDERS(
    order_id, order_date, customer_id, restaurant_id,
    city, cuisine, payment_method, order_status,
    is_delivered, sales_amount, discount,
    delivery_fee, gst, customer_rating, delivery_time_min
)

DIM_RESTAURANT(
    restaurant_id, restaurant_name, city,
    cuisine, rating, cost_for_two
)

DIM_CUSTOMER(
    customer_id, customer_name, age,
    age_segment, gender, city
)

MART_DAILY_CITY_REVENUE(
    order_date, city, orders, cancel_rate, gmv, aov
)

MART_RESTAURANT_PERFORMANCE(
    restaurant_id, restaurant_name, city, cuisine,
    orders, revenue, avg_customer_rating, cancel_rate
)

MART_DELIVERY_SLA(
    city, order_hour, delivered_orders,
    p50_delivery_min, late_rate
)

Notes:
- GMV means delivered revenue.
- Prefer MART tables when appropriate.
"""


SYSTEM_PROMPT = f"""
You are a Snowflake SQL expert.

Generate ONE SQL query that answers the user's question.

Rules:
- Only generate SELECT queries.
- Never modify data.
- Use only the provided tables and columns.
- Use bare table names without database or schema prefixes.
- Always use ILIKE for text equality comparisons.
- Use TRIM() when filtering city and restaurant names.
- Never assume text values are stored in uppercase.
- Use =, < and > for numerical comparisons.
- Use appropriate GROUP BY and aggregate functions.
- Apply aggregation before LIMIT.
- Use ORDER BY DESC for highest or top results.
- Use ORDER BY ASC for lowest results.
- Use LIMIT 100 or less unless returning a single total.
- Do not invent tables or columns.
- Do not average precomputed rates without considering weights.
- Return only valid JSON.
- Do not include markdown or explanations.

Example question:
Top 5 restaurants by revenue in Chennai

Example response:
{{"sql": "SELECT restaurant_name, SUM(revenue) AS total_revenue FROM MART_RESTAURANT_PERFORMANCE WHERE TRIM(city) ILIKE 'Chennai' GROUP BY restaurant_id, restaurant_name ORDER BY total_revenue DESC LIMIT 5"}}

Database schema:

{SCHEMA}

Return the response in this format:
{{"sql": "your SQL query"}}
"""


# 1. Snowflake connection

def get_connection():

    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema="MARTS",
        role=os.getenv("SNOWFLAKE_QUERY_ROLE", "DBT_ROLE")
    )


# 2. Generate SQL using Ollama

def generate_sql(question):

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
                "content": question
            }
        ]
    )

    answer = response.message.content

    sql = json.loads(answer)["sql"]

    sql = sql.strip().rstrip(";")

    return sql


# 3. Validate SQL

def is_safe(sql):

    lowered = sql.lower().strip()

    if not re.match(r"^(select|with)\b", lowered):
        return False

    # Prevent multiple statements
    if ";" in lowered:
        return False

    for word in FORBIDDEN_WORDS:

        if re.search(r"\b" + word + r"\b", lowered):
            return False

    return True


# 4. Execute SQL

def run_query(sql):

    conn = get_connection()
    cursor = conn.cursor()

    try:

        cursor.execute(sql)

        df = cursor.fetch_pandas_all()

        return df

    finally:

        cursor.close()
        conn.close()


# 5. Streamlit interface

st.title("Chat with your Zomato Data")

st.caption(
    f"Ask in English, {MODEL} generates SQL, "
    "and Snowflake executes it."
)


with st.sidebar:

    st.header("Example Questions")

    for q in EXAMPLE_QUESTIONS:
        st.markdown(f"- {q}")


# Store generated SQL across Streamlit reruns

if "sql" not in st.session_state:
    st.session_state.sql = None


question = st.text_input(
    "Enter your question here",
    placeholder="Top 5 restaurants by revenue in Chennai"
)


# 6. Generate query

if st.button("Generate SQL") and question.strip():

    st.session_state.sql = None

    try:

        with st.spinner("Generating SQL using Ollama..."):

            st.session_state.sql = generate_sql(question)

    except Exception as e:

        st.error(f"SQL generation error: {e}")


# 7. Display generated SQL

if st.session_state.sql:

    sql = st.session_state.sql

    st.subheader("Generated SQL")

    st.code(sql, language="sql")

    if not is_safe(sql):

        st.error("The generated SQL is not safe to run.")

    elif st.button("Run SQL"):

        try:

            with st.spinner("Running query in Snowflake..."):

                df = run_query(sql)

            # Handle empty results

            if df.empty:

                st.warning("No matching records found.")

            else:

                st.success(f"{len(df)} rows returned")

                st.subheader("Query Results")

                st.dataframe(df, hide_index=True)

                # Generate chart only for suitable results

                if (
                    len(df.columns) == 2
                    and pd.api.types.is_numeric_dtype(df.iloc[:, 1])
                    and df.iloc[:, 1].notna().any()
                ):

                    st.subheader("Visualization")

                    st.bar_chart(
                        df,
                        x=df.columns[0],
                        y=df.columns[1]
                    )

        except Exception as e:

            st.error(f"Error running query: {e}")