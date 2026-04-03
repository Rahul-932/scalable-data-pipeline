"""
orchestration/dags/full_pipeline_dag.py

Master Airflow DAG for the end-to-end data pipeline.
Runs: Ingestion → Upload to Lake → dbt Transform → Data Quality → Notify

Schedule: Daily at 2 AM UTC
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.models import Variable


# ─── Default Args ───────────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "email_on_failure": True,
    "email_on_retry": False,
    "email": ["data-alerts@yourcompany.com"],
    "execution_timeout": timedelta(hours=2),
}


# ─── Helper Functions ────────────────────────────────────────────────────────

def ingest_api_data(**context):
    """Pull data from source APIs and land in data lake."""
    import sys
    sys.path.insert(0, "/opt/airflow/dags/../")

    from ingestion.api_ingestor import APIIngestor, IngestionConfig
    from ingestion.s3_uploader import DataLakeUploader

    config = IngestionConfig(
        base_url=Variable.get("API_BASE_URL"),
        endpoint="/v1/orders",
        api_key=Variable.get("API_KEY", deserialize_json=False),
        page_size=1000,
    )

    uploader = DataLakeUploader(
        endpoint_url=Variable.get("S3_ENDPOINT_URL"),
        aws_access_key=Variable.get("AWS_ACCESS_KEY"),
        aws_secret_key=Variable.get("AWS_SECRET_KEY"),
        bucket="data-lake",
    )

    ingestor = APIIngestor(config)
    total = 0
    run_id = context["run_id"]

    for batch in ingestor.ingest():
        uploader.upload_records(
            records=batch,
            zone="bronze",
            dataset="orders",
            run_id=run_id,
        )
        total += len(batch)

    context["ti"].xcom_push(key="records_ingested", value=total)
    print(f"✅ Ingested {total} records.")
    return total


def validate_ingestion(**context):
    """Check ingestion record count is above threshold."""
    records_ingested = context["ti"].xcom_pull(
        task_ids="ingest_api_data", key="records_ingested"
    )
    threshold = int(Variable.get("MIN_RECORDS_THRESHOLD", default_var=100))

    if records_ingested < threshold:
        raise ValueError(
            f"Ingestion count {records_ingested} below threshold {threshold}. "
            "Failing pipeline."
        )
    print(f"✅ Validation passed: {records_ingested} records ≥ {threshold}")


def run_data_quality_checks(**context):
    """Run Great Expectations data quality suite."""
    import subprocess

    result = subprocess.run(
        ["great_expectations", "checkpoint", "run", "pipeline_checkpoint"],
        capture_output=True, text=True, cwd="/opt/airflow"
    )

    if result.returncode != 0:
        raise RuntimeError(f"Data quality checks FAILED:\n{result.stderr}")

    print("✅ All data quality checks passed.")


def notify_success(**context):
    """Send success notification (Slack / email)."""
    dag_run = context["dag_run"]
    records = context["ti"].xcom_pull(
        task_ids="ingest_api_data", key="records_ingested"
    )
    print(
        f"🎉 Pipeline completed successfully!\n"
        f"  DAG Run: {dag_run.run_id}\n"
        f"  Records processed: {records}\n"
        f"  Execution date: {context['execution_date']}"
    )
    # In production: send Slack webhook or email here


def notify_failure(**context):
    """Send failure alert."""
    exception = context.get("exception")
    print(
        f"🚨 PIPELINE FAILURE\n"
        f"  Task: {context['task_instance'].task_id}\n"
        f"  Error: {exception}"
    )
    # In production: send PagerDuty / Slack alert here


# ─── DAG Definition ──────────────────────────────────────────────────────────

with DAG(
    dag_id="full_data_pipeline",
    description="End-to-end data pipeline: Ingest → Lake → Transform → Validate",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 2 * * *",       # Daily at 02:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["pipeline", "production", "daily"],
    doc_md="""
## Full Data Pipeline DAG

### Overview
This DAG orchestrates the complete data engineering pipeline:
1. **Ingest** — Pull data from REST APIs with rate limiting & retry
2. **Validate ingestion** — Ensure minimum record count
3. **dbt transform** — Bronze → Silver → Gold layers
4. **Data quality** — Run Great Expectations checks
5. **Notify** — Alert on success or failure

### SLA
Total pipeline should complete within 90 minutes.

### On-call
Data Engineering Team — #data-alerts Slack channel
    """,
) as dag:

    # ── Start ───────────────────────────────────────────────────────────────
    start = EmptyOperator(task_id="start")

    # ── Stage 1: Ingestion ──────────────────────────────────────────────────
    ingest = PythonOperator(
        task_id="ingest_api_data",
        python_callable=ingest_api_data,
        sla=timedelta(minutes=30),
    )

    validate_count = PythonOperator(
        task_id="validate_ingestion_count",
        python_callable=validate_ingestion,
    )

    # ── Stage 2: dbt Transformations ────────────────────────────────────────
    dbt_run_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=(
            "cd /opt/airflow/transformation && "
            "dbt run --select tag:bronze --profiles-dir . "
            "--target prod --no-write-json"
        ),
        sla=timedelta(minutes=20),
    )

    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=(
            "cd /opt/airflow/transformation && "
            "dbt run --select tag:silver --profiles-dir . "
            "--target prod --no-write-json"
        ),
        sla=timedelta(minutes=20),
    )

    dbt_run_gold = BashOperator(
        task_id="dbt_run_gold",
        bash_command=(
            "cd /opt/airflow/transformation && "
            "dbt run --select tag:gold --profiles-dir . "
            "--target prod --no-write-json"
        ),
        sla=timedelta(minutes=15),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "cd /opt/airflow/transformation && "
            "dbt test --profiles-dir . --target prod"
        ),
    )

    # ── Stage 3: Data Quality ───────────────────────────────────────────────
    data_quality = PythonOperator(
        task_id="run_data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    # ── Notifications ───────────────────────────────────────────────────────
    on_success = PythonOperator(
        task_id="notify_success",
        python_callable=notify_success,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    on_failure = PythonOperator(
        task_id="notify_failure",
        python_callable=notify_failure,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.ALL_DONE,
    )

    # ── DAG Dependencies ────────────────────────────────────────────────────
    (
        start
        >> ingest
        >> validate_count
        >> dbt_run_bronze
        >> dbt_run_silver
        >> dbt_run_gold
        >> dbt_test
        >> data_quality
        >> [on_success, on_failure]
        >> end
    )
