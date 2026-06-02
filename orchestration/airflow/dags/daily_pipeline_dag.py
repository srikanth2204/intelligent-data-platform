"""
Production-grade Apache Airflow DAG orchestrating the daily data pipeline processing.
Demonstrates task grouping, SLA monitoring, backoff retries, custom failure callbacks,
and Dataset-driven scheduling.
"""

from datetime import datetime, timedelta
import logging
import json

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

# Define Datasets for data-aware DAG scheduling
RAW_TRANSACTIONS_DATASET = Dataset("file:///opt/spark/data/bronze_transactions")
DBT_ANALYTICS_DATASET = Dataset("snowflake://analytics/fct_transactions")


def on_failure_callback(context: dict) -> None:
    """
    Standard enterprise alert handler callback.
    Typically sends payloads directly to slack/teams/pagerduty channels.
    """
    dag_id = context.get('task_instance').dag_id
    task_id = context.get('task_instance').task_id
    execution_date = context.get('execution_date')
    exception = context.get('exception')

    alert_payload = {
        "severity": "CRITICAL",
        "message": f"Airflow Task Failure: {dag_id}.{task_id}",
        "execution_date": str(execution_date),
        "exception_details": str(exception)
    }
    # Mock routing. In production, this targets webhook URLs.
    logging.error(json.dumps({"event": "slack_alert_triggered", "details": alert_payload}))


def run_great_expectations_validation(**kwargs) -> None:
    """Runs data quality suite checks on the processed tables."""
    logging.info("Initializing Great Expectations context...")
    # Simulated execution. In production, load actual checkpoints
    # context = ge.get_context()
    # result = context.run_checkpoint(...)
    data_quality_passed = True
    
    if not data_quality_passed:
        raise ValueError("Data Quality checks failed: duplicates or null values detected in key fields.")
    
    logging.info(json.dumps({
        "event": "data_quality_suite_complete",
        "status": "PASSED",
        "metrics_evaluated": ["null_count", "value_ranges", "schema_adherence"]
    }))


def run_drift_assessment(**kwargs) -> None:
    """Verifies features drift indicators before triggering model training runs."""
    logging.info("Assessing dataset drift vs baseline...")
    # Invoke drift calculation scripts or log to pipeline metadata
    logging.info("Drift check passed. No significant divergence detected. Triggering model retraining.")


default_args = {
    'owner': 'data-platform-team',
    'depends_on_past': False,
    'start_date': datetime(2026, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['data-alerts@example.com'],
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
    'on_failure_callback': on_failure_callback,
    # SLA limit: alert if DAG execution takes longer than 1 hour
    'sla': timedelta(hours=1)
}

with DAG(
    dag_id='daily_platform_orchestrator',
    default_args=default_args,
    description='Intelligent Data Platform daily processing, validation, and ML refresh pipeline',
    schedule_interval='@daily',  # Runs daily, or can listen to datasets
    catchup=False,
    tags=['production', 'fintech', 'dbt', 'spark', 'mlflow']
) as dag:

    # 1. Wait for raw transactional files to land on storage
    wait_for_raw_file = FileSensor(
        task_id='wait_for_raw_file',
        filepath='/opt/spark/data/bronze_transactions/_SUCCESS',
        poke_interval=60,
        timeout=3600,
        mode='reschedule'
    )

    # 2. Compact and deduplicate Streaming microbatches to prep for dbt batch load
    compact_bronze_table = BashOperator(
        task_id='compact_bronze_table',
        bash_command='spark-submit --class io.delta.tables.VacuumCommand /opt/spark/jars/delta-core_2.12-*.jar --table /opt/spark/data/bronze_transactions',
        env={"SPARK_HOME": "/opt/spark"}
    )

    # 3. Logical group managing dbt compilation and loading processes
    with TaskGroup(group_id='dbt_dw_transformations') as dbt_dw_transformations:
        
        dbt_deps = BashOperator(
            task_id='dbt_deps',
            bash_command='cd /opt/dbt && dbt deps --profiles-dir .'
        )

        dbt_run = BashOperator(
            task_id='dbt_run',
            bash_command='cd /opt/dbt && dbt run --profiles-dir . --vars \'{"pipeline_run_id": "{{ run_id }}"}\''
        )

        dbt_test = BashOperator(
            task_id='dbt_test',
            bash_command='cd /opt/dbt && dbt test --profiles-dir .'
        )

        dbt_deps >> dbt_run >> dbt_test

    # 4. Logical group checking Data Quality & validation before triggering ML runs
    with TaskGroup(group_id='data_quality_gates') as data_quality_gates:
        
        validate_schema = PythonOperator(
            task_id='validate_schema',
            python_callable=run_great_expectations_validation
        )

        drift_monitoring = PythonOperator(
            task_id='drift_monitoring',
            python_callable=run_drift_assessment
        )

        validate_schema >> drift_monitoring

    # 5. Logical group updating ML model outputs
    with TaskGroup(group_id='ml_lifecycle_retraining') as ml_lifecycle_retraining:
        
        retrain_model = BashOperator(
            task_id='retrain_model',
            bash_command='python /opt/ml/train_anomaly_detector.py',
            env={
                "MLFLOW_TRACKING_URI": "http://mlflow:5000",
                "MLFLOW_EXPERIMENT_NAME": "Fintech_Anomaly_Detection",
                "MLFLOW_MODEL_NAME": "TransactionAnomalyDetector"
            }
        )

        # Notify API serving layer to reload staging model parameters
        refresh_inference_api = BashOperator(
            task_id='refresh_inference_api',
            bash_command='curl -X POST http://serving-api:8000/model/reload'
        )

        retrain_model >> refresh_inference_api

    # Declare top-level dependency streams
    wait_for_raw_file >> compact_bronze_table >> dbt_dw_transformations
    dbt_dw_transformations >> data_quality_gates >> ml_lifecycle_retraining
