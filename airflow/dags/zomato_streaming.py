from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator

DBT = "/opt/airflow/dbt_venv/bin/dbt"
DBT_PROJECT = "/opt/airflow/dbt/zomato"

DBT_CMD = f"{DBT} --no-use-colors --no-partial-parse"

PROJECT_ARGS = (
    f"--project-dir {DBT_PROJECT} "
    f"--profiles-dir {DBT_PROJECT}"
)

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "pool": "zomato_dbt_pool"
}

with DAG(
    dag_id="zomato_streaming",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["zomato", "streaming", "incremental"]
) as dag:

    capture_changes = SQLExecuteQueryOperator(
        task_id="capture_changes",
        conn_id="snowflake_default",
        sql="CALL ZOMATO.RAW.CAPTURE_STREAM_CHANGES()",
        autocommit=True
    )

    build_streaming_staging = BashOperator(
        task_id="build_streaming_staging",
        bash_command=(
            f'{DBT_CMD} run '
            f'--select "stg_stream_*" stg_pending_changes '
            f'{PROJECT_ARGS}'
        )
    )

    validate_streaming_data = BashOperator(
        task_id="validate_streaming_data",
        bash_command=(
            f'{DBT_CMD} test '
            f'--select "stg_stream_*" '
            f'{PROJECT_ARGS}'
        )
    )

    build_hybrid_staging = BashOperator(
        task_id="build_hybrid_staging",
        bash_command=(
            f"{DBT_CMD} run "
            f"--select stg_orders stg_order_items stg_reviews "
            f"{PROJECT_ARGS}"
        )
    )

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=(
            f"{DBT_CMD} build "
            f"--select fct_orders fact_order_items "
            f'--vars \'{{"streaming_only": true}}\' '
            f"{PROJECT_ARGS}"
        )
    )

    refresh_marts = BashOperator(
        task_id="refresh_marts",
        bash_command=(
            f'{DBT_CMD} build '
            f'--select "mart_*" --exclude tag:ai '
            f'{PROJECT_ARGS}'
        )
    )

    acknowledge_changes = SQLExecuteQueryOperator(
        task_id="acknowledge_changes",
        conn_id="snowflake_default",
        sql="""
            UPDATE ZOMATO.RAW.CHANGE_QUEUE
            SET processed_at = CURRENT_TIMESTAMP()
            WHERE processed_at IS NULL
        """,
        autocommit=True
    )

    (
        capture_changes
        >> build_streaming_staging
        >> validate_streaming_data
        >> build_hybrid_staging
        >> build_gold
        >> refresh_marts
        >> acknowledge_changes
    )