from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


with DAG(
    dag_id="omnilake_pipeline",
    description="OmniLake Bronze to Silver to Gold pipeline",
    start_date=datetime(2026, 12, 3),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "omnilake",
        "retries": 0,
    },
    tags=["omnilake", "depi"],
) as dag:

    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=(
             "PYTHONPATH=. python src/ingestion/binance_ingestor.py "
             "--symbols BTCUSDT --granularity daily --date 2026-09-01"
        ),
        cwd="/opt/omnilake",
    )

    process_silver = BashOperator(
        task_id="process_silver",
        bash_command=(
             "PYTHONPATH=. python src/silver/run_silver.py "
             "--symbols BTCUSDT --date 2026-09-01"
        ),
        cwd="/opt/omnilake",
    )

    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=(
             "PYTHONPATH=. python gold/run_gold.py "
             "--symbol BTCUSDT --interval 1h --date 2026-09-01 --with-daily"
        ),
        cwd="/opt/omnilake",
    )

    ingest_bronze >> process_silver >> build_gold
