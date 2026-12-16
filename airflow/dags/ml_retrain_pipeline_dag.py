from datetime import datetime, timedelta
import os
import sys

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator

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


def _task_retrain_gate(**context):
    mlops = _load_mlops()
    ti = context["ti"]
    feature_meta = ti.xcom_pull(task_ids="build_sync_feature_store")
    params = context.get("params") or {}
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    force = bool(conf.get("force_retrain", params.get("force_retrain", False)))
    min_hours = int(conf.get("min_new_hours", params.get("min_new_hours", 168)))
    return mlops.check_retrain_gate(feature_meta, force_retrain=force, min_new_hours=min_hours)


def _task_train_challenger(**context):
    mlops = _load_mlops()
    ti = context["ti"]
    feature_meta = ti.xcom_pull(task_ids="build_sync_feature_store")
    params = context.get("params") or {}
    conf = (context.get("dag_run").conf or {}) if context.get("dag_run") else {}
    seed = int(conf.get("seed", params.get("seed", 42)))
    train_mode = str(conf.get("train_mode", params.get("train_mode", "auto")))
    return mlops.train_challenger_bundle(feature_meta, run_id=context["run_id"], seed=seed, train_mode=train_mode)


def _task_champion_challenger_gate(**context):
    mlops = _load_mlops()
    ti = context["ti"]
    feature_meta = ti.xcom_pull(task_ids="build_sync_feature_store")
    candidate_meta = ti.xcom_pull(task_ids="train_challenger_models")
    return mlops.evaluate_champion_vs_challenger(feature_meta, candidate_meta, run_id=context["run_id"])


def _task_publish_predictions(**context):
    mlops = _load_mlops()
    ti = context["ti"]
    feature_meta = ti.xcom_pull(task_ids="build_sync_feature_store")
    return mlops.run_inference_and_publish_gold(
        run_id=context["run_id"],
        feature_s3_key=feature_meta["s3_key"],
    )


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
    dag_id="ml_retrain_pipeline",
    description="Automated MLOps Expanding-Window Retrain, Hour-ACI Calibration & Champion-Challenger Gate",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 11, 1),
    schedule="0 4 1 * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    tags=["mlops", "retrain", "smamba", "itransformer", "xgboost"],
    on_success_callback=alert_dag_success,
    on_failure_callback=alert_dag_failure,
    params={
        "force_retrain": Param(False, type="boolean"),
        "min_new_hours": Param(168, type="integer"),
        "seed": Param(42, type="integer"),
        "train_mode": Param("auto", type="string", enum=["auto", "warm_start", "scratch"]),
    },
) as dag:
    t_features = PythonOperator(
        task_id="build_sync_feature_store",
        python_callable=_task_build_feature_store,
    )
    t_gate = ShortCircuitOperator(
        task_id="retrain_gate",
        python_callable=_task_retrain_gate,
    )
    t_train = PythonOperator(
        task_id="train_challenger_models",
        python_callable=_task_train_challenger,
    )
    t_eval = PythonOperator(
        task_id="champion_challenger_gate",
        python_callable=_task_champion_challenger_gate,
    )
    t_publish = PythonOperator(
        task_id="publish_champion_predictions",
        python_callable=_task_publish_predictions,
    )

    t_features >> t_gate >> t_train >> t_eval >> t_publish
