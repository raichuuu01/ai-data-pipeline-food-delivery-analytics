FROM apache/airflow:3.0.3

RUN pip install --no-cache-dir --timeout 300 --retries 10 \
    apache-airflow-providers-snowflake \
    apache-airflow-providers-fab \
    openai

RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install \
    --no-cache-dir --timeout 300 --retries 10 \
    "dbt-core==1.12.8" \
    "dbt-snowflake==1.12.6"

RUN pip install --timeout 300 --retries 10 \
    ollama snowflake-connector-python python-dotenv