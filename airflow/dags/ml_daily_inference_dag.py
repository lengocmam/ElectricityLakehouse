from datetime import datetime, timedelta
import os
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

try:
    from monitoring import (
        alert_dag_failure,
        alert_dag_success,
        alert_task_failure,
        alert_task_retry,
        check_duration_anomaly_and_audit,
        init_audit_table,
        record_task_start_audit,
    )
except ImportError:
    plugin_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "plugins"))
    if plugin_dir not in sys.path:
        sys.path.insert(0, plugin_dir)
    from monitoring import (
        alert_dag_failure,
        alert_dag_success,
        alert_task_failure,
        alert_task_retry,
        check_duration_anomaly_and_audit,
        init_audit_table,
        record_task_start_audit,
    )

init_audit_table()

ML_DIR = "/opt/lakehouse/scripts/ml"


def _load_mlops():
    if ML_DIR not in sys.path:
        sys.path.insert(0, ML_DIR)
    import mlops_pipeline
    return mlops_pipeline


def _task_build_feature_store(**context):
    mlops = _load_mlops()
    return mlops.build_sync_feature_store(run_id=context["run_id"])


def _task_run_inference(**context):
    mlops = _load_mlops()
    ti = context["ti"]
    feature_meta = ti.xcom_pull(task_ids="build_sync_feature_store")
    return mlops.run_inference_and_publish_gold(
        run_id=context["run_id"],
        feature_s3_key=feature_meta["s3_key"],
    )


def _task_check_drift(**context):
    ti = context["ti"]
    summary = ti.xcom_pull(task_ids="run_daily_inference_and_publish") or {}
    detected = bool(summary.get("drift_detected", False))
    print(f"[MLOps] Daily Drift Monitor: drift_detected={detected} | reason={summary.get('drift_reason')}", flush=True)
    return detected


DEFAULT_ARGS = {
    "owner": "mlops",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "on_execute_callback": record_task_start_audit,
    "on_failure_callback": alert_task_failure,
    "on_retry_callback": alert_task_retry,
    "on_success_callback": check_duration_anomaly_and_audit,
}


with DAG(
    dag_id="ml_daily_inference",
    description="Daily Champion Inference, Gold Dispatch Publish & Concept Drift Monitor",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 11, 1),
    schedule="30 3 * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["mlops", "inference", "drift", "dispatch"],
    on_success_callback=alert_dag_success,
    on_failure_callback=alert_dag_failure,
) as dag:
    t_features = PythonOperator(
        task_id="build_sync_feature_store",
        python_callable=_task_build_feature_store,
    )
    t_infer = PythonOperator(
        task_id="run_daily_inference_and_publish",
        python_callable=_task_run_inference,
    )
    t_drift = ShortCircuitOperator(
        task_id="check_drift_trigger",
        python_callable=_task_check_drift,
    )
    t_trigger = TriggerDagRunOperator(
        task_id="trigger_ml_retrain_on_drift",
        trigger_dag_id="ml_retrain_pipeline",
        conf={"force_retrain": True},
        wait_for_completion=False,
    )

    t_features >> t_infer >> t_drift >> t_trigger
