"""Pipeline Monitoring, Anomaly Detection & Alerting Module for Lakehouse."""
from contextlib import contextmanager
from datetime import date, datetime, timezone
import json
import logging
import math
import os
import re
import time
from typing import Any, Iterator, Optional
import urllib.request

logger = logging.getLogger(__name__)

try:
    import psycopg2
except ImportError:
    try:
        import psycopg as psycopg2
    except ImportError:
        psycopg2 = None


def _get_db_connection(max_retries: int = 3, retry_delay: float = 0.5):
    """Establish connection to PostgreSQL lakehouse_control database with bounded retry."""
    if not psycopg2:
        logger.warning("Neither psycopg2 nor psycopg is installed. Monitoring DB logging disabled.")
        return None

    last_exc = None
    for attempt in range(1, max_retries + 1):
        try:
            return psycopg2.connect(
                host=os.environ.get("WATERMARK_DB_HOST", "postgres"),
                port=os.environ.get("WATERMARK_DB_PORT", "5432"),
                dbname=os.environ.get("WATERMARK_DB_NAME", "lakehouse_control"),
                user=os.environ.get("WATERMARK_DB_USER", "lakehouse_control"),
                password=os.environ.get("WATERMARK_DB_PASSWORD", "lakehouse_control"),
                connect_timeout=3,
            )
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                time.sleep(retry_delay * attempt)

    logger.warning("Could not connect to monitoring database after %d attempts: %s", max_retries, last_exc)
    return None


@contextmanager
def _db_cursor() -> Iterator[Any]:
    """Yield a transactional DB cursor or None if the monitoring DB is unavailable."""
    conn = _get_db_connection()
    if not conn:
        yield None
        return
    try:
        with conn:
            with conn.cursor() as cur:
                yield cur
    finally:
        conn.close()


def _clean_param_val(val: Any) -> Any:
    """Normalize parameter values: turn string 'None'/'null'/empty into None."""
    if val is None:
        return None
    if isinstance(val, str) and val.strip() in ("", "None", "null", "NULL"):
        return None
    return val


def _to_float(val: Any) -> Optional[float]:
    """Safely convert numeric values to float, rejecting booleans and non-numeric types."""
    if val is None or isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    return float(val)


def _lookup_by_task_id(mapping: dict[str, Any], task_id: str) -> Any:
    """Resolve full 'group.task' id with fallback to bare 'task' id."""
    value = mapping.get(task_id)
    if not value and "." in task_id:
        value = mapping.get(task_id.split(".")[-1])
    return value


def _silver_lineage(bronze_tbl: str, silver_name: str) -> list[tuple[str, str, str, str, str]]:
    """Build standard Silver main + reject lineage edges from a Bronze table."""
    src = f"nessie.bronze.{bronze_tbl}"
    return [
        (src, "BRONZE", f"nessie.silver.{silver_name}", "SILVER", f"silver/write_silver.py:{silver_name}"),
        (src, "BRONZE", f"nessie.silver.{silver_name}_reject", "SILVER", f"silver/write_silver.py:{silver_name}_reject"),
    ]


def _gold_fact_lineage(silver_tbl: str, fact_name: str) -> list[tuple[str, str, str, str, str]]:
    """Build standard Gold fact lineage edge from a Silver table."""
    return [
        (f"nessie.silver.{silver_tbl}", "SILVER", f"nessie.gold.{fact_name}", "GOLD", f"gold/write_gold.py:{fact_name}"),
    ]


TASK_DATASET_MAP: dict[str, str] = {
    "bronze_ingestion.ingest_evn": "evn",
    "bronze_ingestion.ingest_evn_hydro": "evn_hydro",
    "bronze_ingestion.ingest_nsmo_load": "nsmo_load",
    "bronze_ingestion.ingest_nsmo_power": "nsmo_power",
    "bronze_ingestion.ingest_open_meteo": "open_meteo",
    "silver_processing.silver_power_daily": "power_daily",
    "silver_processing.silver_generation": "generation",
    "silver_processing.silver_hydro": "hydro",
    "silver_processing.silver_load": "nsmo_load",
    "silver_processing.silver_power_hourly": "power_hourly",
    "silver_processing.silver_weather_daily": "weather_daily",
    "silver_processing.silver_weather_hourly": "weather_hourly",
    "gold_processing.gold_dimensions": "dims",
    "gold_processing.gold_load_hourly": "nsmo_load",
    "gold_processing.gold_generation_power_hourly": "fact_generation_power_hourly",
    "gold_processing.gold_weather_hourly": "fact_weather_hourly",
    "gold_processing.gold_weather_daily": "fact_weather_daily",
    "gold_processing.gold_hydro_status": "fact_hydro_status",
    "gold_processing.gold_generation_daily": "fact_generation_daily",
    "gold_processing.gold_generation_power_daily": "fact_generation_power_daily",
}

_GENERATED_GOLD_DIMS = (
    "dim_date",
    "dim_time",
    "dim_region",
    "dim_location",
    "dim_energy_source",
    "dim_period",
)

LINEAGE_REGISTRY: dict[str, list[tuple[str, str, str, str, str]]] = {
    "bronze_ingestion.ingest_evn": [
        ("api.evn.com.vn", "SOURCE", "nessie.bronze.evn", "BRONZE", "bronze/ingest_bronze.py:evn"),
    ],
    "bronze_ingestion.ingest_evn_hydro": [
        ("api.evn.com.vn/hydro", "SOURCE", "nessie.bronze.evn_hydro", "BRONZE", "bronze/ingest_bronze.py:evn_hydro"),
    ],
    "bronze_ingestion.ingest_nsmo_load": [
        ("www.nsmo.vn", "SOURCE", "nessie.bronze.nsmo_load", "BRONZE", "bronze/ingest_bronze.py:nsmo_load"),
    ],
    "bronze_ingestion.ingest_nsmo_power": [
        ("www.nsmo.vn", "SOURCE", "nessie.bronze.nsmo_power", "BRONZE", "bronze/nsmo_power.py"),
    ],
    "bronze_ingestion.ingest_open_meteo": [
        ("archive-api.open-meteo.com", "SOURCE", "nessie.bronze.open_meteo", "BRONZE", "bronze/ingest_bronze.py:open_meteo"),
    ],
    "silver_processing.silver_power_daily": _silver_lineage("evn", "power_daily"),
    "silver_processing.silver_generation": _silver_lineage("evn", "generation"),
    "silver_processing.silver_hydro": _silver_lineage("evn_hydro", "hydro"),
    "silver_processing.silver_load": _silver_lineage("nsmo_load", "load"),
    "silver_processing.silver_power_hourly": _silver_lineage("nsmo_power", "power_hourly"),
    "silver_processing.silver_weather_daily": _silver_lineage("open_meteo", "weather_daily"),
    "silver_processing.silver_weather_hourly": _silver_lineage("open_meteo", "weather_hourly"),
    "gold_processing.gold_dimensions": [
        ("nessie.silver.hydro", "SILVER", "nessie.gold.dim_plant", "GOLD", "gold/write_gold.py:dim_plant"),
        *[
            ("generator", "SOURCE", f"nessie.gold.{dim}", "GOLD", f"gold/write_gold.py:{dim}")
            for dim in _GENERATED_GOLD_DIMS
        ],
    ],
    "gold_processing.gold_load_hourly": _gold_fact_lineage("load", "fact_load_hourly"),
    "gold_processing.gold_generation_power_hourly": _gold_fact_lineage("power_hourly", "fact_generation_power_hourly"),
    "gold_processing.gold_weather_hourly": _gold_fact_lineage("weather_hourly", "fact_weather_hourly"),
    "gold_processing.gold_weather_daily": _gold_fact_lineage("weather_daily", "fact_weather_daily"),
    "gold_processing.gold_hydro_status": _gold_fact_lineage("hydro", "fact_hydro_status"),
    "gold_processing.gold_generation_daily": _gold_fact_lineage("generation", "fact_generation_daily"),
    "gold_processing.gold_generation_power_daily": _gold_fact_lineage("power_daily", "fact_generation_power_daily"),
}

NSMO_TASKS: frozenset[str] = frozenset({
    "bronze_ingestion.ingest_nsmo_power",
    "silver_processing.silver_power_hourly",
    "gold_processing.gold_generation_power_hourly",
    "silver_processing.silver_load",
    "gold_processing.gold_load_hourly",
})


def _extract_task_context(context: dict[str, Any], default_mode: Optional[str] = None) -> dict[str, Any]:
    """Extract normalized task metadata and run parameters from an Airflow callback context."""
    ti = context.get("task_instance")
    task = context.get("task")
    dag = context.get("dag")

    dag_id = dag.dag_id if dag else (ti.dag_id if ti else "unknown_dag")
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id") or (ti.run_id if ti else "unknown_run")
    try_number = ti.try_number if ti else 1

    params = context.get("params") or {}
    mode = _clean_param_val(params.get("run_mode")) or default_mode
    start_date = _clean_param_val(params.get("start_date"))
    end_date = _clean_param_val(params.get("end_date"))

    logical_dt = context.get("logical_date") or context.get("execution_date")
    fallback_date = logical_dt.date() if hasattr(logical_dt, "date") else logical_dt
    if start_date is None and fallback_date is not None:
        start_date = fallback_date
    if end_date is None and fallback_date is not None:
        end_date = fallback_date

    return {
        "ti": ti,
        "task": task,
        "dag_id": dag_id,
        "task_id": task_id,
        "run_id": run_id,
        "try_number": try_number,
        "logical_date": logical_dt,
        "dataset_name": _lookup_by_task_id(TASK_DATASET_MAP, task_id),
        "mode": mode,
        "start_date": start_date,
        "end_date": end_date,
    }


def _extract_dag_context(context: dict[str, Any]) -> dict[str, Any]:
    """Extract normalized DAG run metadata from an Airflow DAG-level callback context."""
    dag = context.get("dag")
    dag_run = context.get("dag_run")
    dag_id = dag.dag_id if dag else (dag_run.dag_id if dag_run else "unknown_dag")
    run_id = dag_run.run_id if dag_run else context.get("run_id", "unknown_run")
    start_time = dag_run.start_date if dag_run else None
    end_time = (dag_run.end_date if dag_run else None) or datetime.now(timezone.utc)
    duration = (end_time - start_time).total_seconds() if (start_time and end_time) else None

    return {
        "dag_run": dag_run,
        "dag_id": dag_id,
        "run_id": run_id,
        "logical_date": dag_run.logical_date if dag_run else context.get("logical_date"),
        "run_type": dag_run.run_type if dag_run else None,
        "start_time": start_time,
        "end_time": end_time,
        "duration": duration,
    }


def _record_task_lineage(
    dag_id: str,
    task_id: str,
    run_id: Optional[str],
    records_written: Optional[int] = None,
    records_rejected: Optional[int] = None,
) -> None:
    """Record registered table lineage for a completed task with committed rows."""
    entries = _lookup_by_task_id(LINEAGE_REGISTRY, task_id)
    if not entries:
        return

    try:
        with _db_cursor() as cur:
            if cur is None:
                return
            for src_name, src_layer, tgt_name, tgt_layer, transform in entries:
                is_reject = tgt_name.endswith("_reject")
                if is_reject and records_rejected == 0:
                    continue
                if not is_reject and records_written == 0:
                    continue
                cur.execute(
                    """
                    INSERT INTO data_lineage (
                        run_id, dag_id, task_id, source_name, source_layer,
                        target_name, target_layer, transformation_name
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (dag_id, task_id, run_id, source_name, target_name) DO NOTHING;
                    """,
                    (run_id, dag_id, task_id, src_name, src_layer, tgt_name, tgt_layer, transform),
                )
    except Exception as exc:
        logger.warning("Failed to record data lineage for %s: %s", task_id, exc)


def _sanitize_message(message: str) -> str:
    """Redact sensitive credentials, tokens, or passwords from alert texts."""
    clean = re.sub(
        r'(token|password|secret|access_key|api_key)[=:]\s*["\']?[^"\'\s&]+["\']?',
        r"\1=***",
        message,
        flags=re.IGNORECASE,
    )
    return re.sub(r"bot\d+:[A-Za-z0-9_-]+", "bot***:***", clean)


def _post_json(url: str, payload: dict[str, Any], timeout: int = 5) -> int:
    """Send a JSON HTTP POST request and return the HTTP status code."""
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return getattr(resp, "status", 200)


def _send_alert(
    message: str,
    level: str = "INFO",
    dag_id: Optional[str] = None,
    task_id: Optional[str] = None,
    run_id: Optional[str] = None,
    dataset_name: Optional[str] = None,
    alert_type: Optional[str] = None,
) -> None:
    """Dispatch alert notification to Telegram Bot or Webhook and log into alert_event table."""
    sanitized_message = _sanitize_message(message)
    logger.log(getattr(logging, level, logging.INFO), "%s", sanitized_message)

    resolved_type = alert_type or {
        "ERROR": "TASK_FAILURE",
        "WARNING": "TASK_RETRY",
    }.get(level, "GENERAL_ALERT")

    alert_id = None
    try:
        with _db_cursor() as cur:
            if cur is not None:
                cur.execute(
                    """
                    INSERT INTO alert_event (
                        dag_id, task_id, run_id, dataset_name, alert_type,
                        severity, status, message, notification_status
                    ) VALUES (%s, %s, %s, %s, %s, %s, 'OPEN', %s, 'PENDING')
                    RETURNING alert_id;
                    """,
                    (dag_id, task_id, run_id, dataset_name, resolved_type, level, sanitized_message),
                )
                row = cur.fetchone()
                if row:
                    alert_id = row[0]
    except Exception as exc:
        logger.warning("Could not persist alert event to database: %s", exc)

    bot_token = os.environ.get("TELEGRAM_BOT_TOKEN")
    chat_id = os.environ.get("TELEGRAM_CHAT_ID")
    webhook_url = os.environ.get("ALERT_WEBHOOK_URL")

    channels: list[tuple[str, str, dict[str, Any]]] = []
    if bot_token and chat_id:
        channels.append((
            "Telegram",
            f"https://api.telegram.org/bot{bot_token}/sendMessage",
            {"chat_id": chat_id, "text": sanitized_message},
        ))
    if webhook_url:
        channels.append(("Webhook", webhook_url, {"text": sanitized_message}))

    if not channels:
        notification_status = "NOT_CONFIGURED"
        notification_error = None
    else:
        errors: list[str] = []
        sent_any = False
        for channel_name, url, payload in channels:
            try:
                if _post_json(url, payload) < 400:
                    sent_any = True
                    logger.debug("%s alert sent successfully.", channel_name)
            except Exception as exc:
                clean_err = _sanitize_message(str(exc))
                errors.append(f"{channel_name}: {clean_err}")
                logger.warning("Failed to dispatch %s alert: %s", channel_name, clean_err)

        notification_error = "; ".join(errors) if errors else None
        notification_status = "FAILED" if errors else ("SENT" if sent_any else "FAILED")

    if alert_id:
        try:
            with _db_cursor() as cur:
                if cur is not None:
                    cur.execute(
                        """
                        UPDATE alert_event
                        SET notification_status = %s, notification_error = %s
                        WHERE alert_id = %s;
                        """,
                        (notification_status, notification_error, alert_id),
                    )
        except Exception as exc:
            logger.warning("Failed to update alert notification status: %s", exc)


def _get_task_baseline(task_id: str, dag_id: str, limit: int = 15) -> tuple[Optional[float], Optional[float], int]:
    """Query historical successful task durations to calculate mean and standard deviation."""
    durations: list[float] = []
    try:
        with _db_cursor() as cur:
            if cur is None:
                return None, None, 0
            cur.execute(
                """
                SELECT duration_seconds
                FROM pipeline_task_audit
                WHERE task_id = %s AND dag_id = %s AND state = 'SUCCESS' AND is_anomaly = FALSE
                ORDER BY start_time DESC
                LIMIT %s;
                """,
                (task_id, dag_id, limit),
            )
            durations = [r[0] for r in cur.fetchall() if r[0] is not None and r[0] > 0]
    except Exception as exc:
        logger.warning("Failed to query baseline for %s: %s", task_id, exc)

    count = len(durations)
    if count == 0:
        return None, None, 0

    mean_sec = sum(durations) / count
    if count == 1:
        return mean_sec, 0.0, 1

    variance = sum((x - mean_sec) ** 2 for x in durations) / (count - 1)
    return mean_sec, math.sqrt(variance), count


def _check_duration_anomaly(
    task_id: str, dag_id: str, duration_seconds: float
) -> tuple[bool, Optional[str], Optional[float]]:
    """Evaluate if task execution duration is abnormal using Dynamic Thresholding & Z-Score."""
    mean_sec, std_sec, count = _get_task_baseline(task_id, dag_id)
    if mean_sec is None or count < 3:
        return False, None, mean_sec

    threshold = max(mean_sec + 2.5 * (std_sec or 0.0), 2.0 * mean_sec, 60.0)
    if duration_seconds > threshold:
        spike_pct = ((duration_seconds / mean_sec) - 1.0) * 100.0
        reason = (
            f"Duration {duration_seconds:.1f}s exceeded threshold {threshold:.1f}s "
            f"(Baseline mean: {mean_sec:.1f}s, spike: +{spike_pct:.1f}% over {count} historical runs)"
        )
        return True, reason, mean_sec

    return False, None, mean_sec


_TASK_AUDIT_KEYS = (
    "dag_id", "task_id", "run_id", "logical_date",
    "try_number", "dataset_name", "mode", "start_date", "end_date",
)
_DAG_AUDIT_KEYS = (
    "dag_id", "run_id", "logical_date", "run_type", "start_time", "end_time",
)


def _record_task_audit(
    dag_id: str,
    task_id: str,
    run_id: str,
    state: str,
    logical_date: Optional[datetime],
    start_time: Optional[datetime],
    end_time: Optional[datetime],
    duration_seconds: Optional[float],
    baseline_avg_seconds: Optional[float] = None,
    try_number: int = 1,
    is_anomaly: bool = False,
    anomaly_reason: Optional[str] = None,
    error_message: Optional[str] = None,
    dataset_name: Optional[str] = None,
    records_read: Optional[int] = None,
    records_written: Optional[int] = None,
    records_rejected: Optional[int] = None,
    mode: Optional[str] = None,
    start_date: Optional[Any] = None,
    end_date: Optional[Any] = None,
) -> None:
    """Insert or update task execution record into pipeline_task_audit table."""
    params = (
        dag_id, task_id, run_id,
        logical_date if isinstance(logical_date, (datetime, date)) else None,
        start_time if isinstance(start_time, (datetime, date)) else None,
        end_time if isinstance(end_time, (datetime, date)) else None,
        _to_float(duration_seconds), _to_float(baseline_avg_seconds),
        state, try_number, is_anomaly, anomaly_reason, error_message,
        _clean_param_val(dataset_name), records_read, records_written, records_rejected,
        _clean_param_val(mode), _clean_param_val(start_date), _clean_param_val(end_date),
    )

    try:
        with _db_cursor() as cur:
            if cur is None:
                return
            cur.execute(
                """
                INSERT INTO pipeline_task_audit (
                    dag_id, task_id, run_id, logical_date, start_time, end_time,
                    duration_seconds, baseline_avg_seconds, state, try_number,
                    is_anomaly, anomaly_reason, error_message, dataset_name,
                    records_read, records_written, records_rejected, mode, start_date, end_date
                ) VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (dag_id, task_id, run_id, try_number) DO UPDATE SET
                    logical_date = COALESCE(pipeline_task_audit.logical_date, EXCLUDED.logical_date),
                    start_time = COALESCE(pipeline_task_audit.start_time, EXCLUDED.start_time),
                    end_time = COALESCE(EXCLUDED.end_time, pipeline_task_audit.end_time),
                    duration_seconds = COALESCE(EXCLUDED.duration_seconds, pipeline_task_audit.duration_seconds),
                    baseline_avg_seconds = COALESCE(EXCLUDED.baseline_avg_seconds, pipeline_task_audit.baseline_avg_seconds),
                    state = EXCLUDED.state,
                    is_anomaly = CASE WHEN EXCLUDED.is_anomaly IS TRUE THEN TRUE ELSE pipeline_task_audit.is_anomaly END,
                    anomaly_reason = COALESCE(EXCLUDED.anomaly_reason, pipeline_task_audit.anomaly_reason),
                    error_message = COALESCE(EXCLUDED.error_message, pipeline_task_audit.error_message),
                    dataset_name = COALESCE(EXCLUDED.dataset_name, pipeline_task_audit.dataset_name),
                    records_read = COALESCE(EXCLUDED.records_read, pipeline_task_audit.records_read),
                    records_written = COALESCE(EXCLUDED.records_written, pipeline_task_audit.records_written),
                    records_rejected = COALESCE(EXCLUDED.records_rejected, pipeline_task_audit.records_rejected),
                    mode = COALESCE(EXCLUDED.mode, pipeline_task_audit.mode),
                    start_date = COALESCE(EXCLUDED.start_date, pipeline_task_audit.start_date),
                    end_date = COALESCE(EXCLUDED.end_date, pipeline_task_audit.end_date);
                """,
                params,
            )
    except Exception as exc:
        logger.warning("Failed to record task audit for %s: %s", task_id, exc)


def _record_dag_audit(
    dag_id: str,
    run_id: str,
    state: str,
    logical_date: Optional[datetime] = None,
    run_type: Optional[str] = None,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
    duration_seconds: Optional[float] = None,
    error_message: Optional[str] = None,
) -> None:
    """Insert or update DAG Run lifecycle record in pipeline_dag_audit table."""
    try:
        with _db_cursor() as cur:
            if cur is None:
                return
            cur.execute(
                """
                INSERT INTO pipeline_dag_audit (
                    dag_id, run_id, logical_date, run_type, start_time, end_time,
                    duration_seconds, state, error_message
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (dag_id, run_id) DO UPDATE SET
                    logical_date = COALESCE(pipeline_dag_audit.logical_date, EXCLUDED.logical_date),
                    run_type = COALESCE(pipeline_dag_audit.run_type, EXCLUDED.run_type),
                    start_time = COALESCE(pipeline_dag_audit.start_time, EXCLUDED.start_time),
                    end_time = COALESCE(EXCLUDED.end_time, pipeline_dag_audit.end_time),
                    duration_seconds = COALESCE(EXCLUDED.duration_seconds, pipeline_dag_audit.duration_seconds),
                    state = EXCLUDED.state,
                    error_message = COALESCE(EXCLUDED.error_message, pipeline_dag_audit.error_message);
                """,
                (dag_id, run_id, logical_date, run_type, start_time, end_time, duration_seconds, state, error_message),
            )
    except Exception as exc:
        logger.warning("Failed to record DAG audit for %s / %s: %s", dag_id, run_id, exc)


def record_task_start_audit(context: dict[str, Any]) -> None:
    """Callback triggered on task execution start (on_execute_callback)."""
    ctx = _extract_task_context(context, default_mode="incremental")
    ti = ctx["ti"]
    _record_task_audit(
        **{k: ctx[k] for k in _TASK_AUDIT_KEYS},
        state="RUNNING",
        start_time=ti.start_date if (ti and ti.start_date) else datetime.now(timezone.utc),
        end_time=None,
        duration_seconds=None,
    )


def alert_task_failure(context: dict[str, Any]) -> None:
    """Callback triggered when a task fails."""
    ctx = _extract_task_context(context)
    ti, task = ctx["ti"], ctx["task"]
    max_tries = task.retries if task else 2
    duration_sec = ti.duration if ti and ti.duration else None
    exception = context.get("exception")
    error_summary = str(exception)[:400] if exception else "Task failed with unhandled exception"
    log_url = ti.log_url if ti else "N/A"

    _record_task_audit(
        **{k: ctx[k] for k in _TASK_AUDIT_KEYS},
        state="FAILED",
        start_time=ti.start_date if ti else None,
        end_time=ti.end_date if ti else datetime.now(timezone.utc),
        duration_seconds=duration_sec,
        is_anomaly=False,
        error_message=error_summary,
    )

    alert_msg = (
        f"Task thất bại: {ctx['task_id']}\n"
        f"DAG: {ctx['dag_id']}\n"
        f"Lần thử: {ctx['try_number']}/{max_tries}\n"
        + (f"Thời gian chạy: {duration_sec:.1f} giây\n" if duration_sec is not None else "")
        + f"Nguyên nhân: {error_summary}\n"
        f"Log Airflow: {log_url}"
    )
    _send_alert(
        alert_msg, level="ERROR", dag_id=ctx["dag_id"], task_id=ctx["task_id"],
        run_id=ctx["run_id"], dataset_name=ctx["dataset_name"], alert_type="TASK_FAILURE",
    )


def alert_task_retry(context: dict[str, Any]) -> None:
    """Callback triggered when a task is scheduled for retry."""
    ctx = _extract_task_context(context)
    ti, task = ctx["ti"], ctx["task"]
    max_tries = task.retries if task else 2
    exception = context.get("exception")
    error_summary = str(exception)[:200] if exception else "Retry triggered"

    _record_task_audit(
        **{k: ctx[k] for k in _TASK_AUDIT_KEYS},
        state="UP_FOR_RETRY",
        start_time=ti.start_date if ti else None,
        end_time=ti.end_date if ti else None,
        duration_seconds=ti.duration if ti else None,
        error_message=error_summary,
    )

    alert_msg = (
        f"Task sẽ được thử lại: {ctx['task_id']}\n"
        f"DAG: {ctx['dag_id']}\n"
        f"Lần thử: {ctx['try_number']}/{max_tries}\n"
        f"Nguyên nhân: {error_summary}"
    )
    _send_alert(
        alert_msg, level="WARNING", dag_id=ctx["dag_id"], task_id=ctx["task_id"],
        run_id=ctx["run_id"], dataset_name=ctx["dataset_name"], alert_type="TASK_RETRY",
    )


def check_duration_anomaly_and_audit(context: dict[str, Any]) -> None:
    """Callback triggered on successful task execution to audit, trace lineage, and detect duration anomalies."""
    ctx = _extract_task_context(context)
    ti = ctx["ti"]
    dag_id, task_id, run_id, try_number = ctx["dag_id"], ctx["task_id"], ctx["run_id"], ctx["try_number"]
    duration_sec = ti.duration if ti and ti.duration else 0.0

    app_state = None
    records_written = records_rejected = None
    if task_id in NSMO_TASKS:
        try:
            with _db_cursor() as cur:
                if cur is not None:
                    cur.execute(
                        "SELECT state, records_written, records_rejected FROM pipeline_task_audit "
                        "WHERE dag_id = %s AND task_id = %s AND run_id = %s AND try_number = %s;",
                        (dag_id, task_id, run_id, try_number),
                    )
                    row = cur.fetchone()
                    if row:
                        app_state, records_written, records_rejected = row
        except Exception as exc:
            logger.warning("Failed to read NSMO task metrics for %s: %s", task_id, exc)

    is_anomaly, reason, baseline_mean = _check_duration_anomaly(task_id, dag_id, duration_sec)

    _record_task_audit(
        **{k: ctx[k] for k in _TASK_AUDIT_KEYS},
        state="NO_DATA" if app_state == "NO_DATA" else "SUCCESS",
        start_time=ti.start_date if ti else None,
        end_time=ti.end_date if ti else None,
        duration_seconds=duration_sec,
        baseline_avg_seconds=baseline_mean,
        is_anomaly=is_anomaly,
        anomaly_reason=reason,
    )

    if task_id in NSMO_TASKS:
        if records_written is not None or records_rejected is not None:
            _record_task_lineage(
                dag_id=dag_id, task_id=task_id, run_id=run_id,
                records_written=records_written, records_rejected=records_rejected,
            )
    else:
        _record_task_lineage(dag_id=dag_id, task_id=task_id, run_id=run_id)

    if is_anomaly and baseline_mean:
        spike_pct = ((duration_sec / baseline_mean) - 1.0) * 100.0
        alert_msg = (
            f"Task chạy lâu hơn mức thông thường: {task_id}\n"
            f"DAG: {dag_id}\n"
            f"Thời gian chạy: {duration_sec:.1f} giây\n"
            f"Trung bình lịch sử: {baseline_mean:.1f} giây\n"
            f"Tăng: {spike_pct:.1f}%\n"
            "Kiểm tra tải Spark và số lượng bản ghi của phân vùng."
        )
        _send_alert(
            alert_msg, level="WARNING", dag_id=dag_id, task_id=task_id,
            run_id=run_id, dataset_name=ctx["dataset_name"], alert_type="DURATION_ANOMALY",
        )


def alert_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    """Callback triggered when an SLA is missed."""
    dag_id = dag.dag_id if dag else "unknown_dag"
    blocking_names = [t.task_id for t in blocking_task_list] if blocking_task_list else []
    alert_msg = (
        f"DAG trễ SLA: {dag_id}\n"
        f"Task đang chặn: {', '.join(blocking_names) if blocking_names else 'Không xác định'}\n"
        "Kiểm tra các task đang chặn và tài nguyên hệ thống."
    )
    _send_alert(alert_msg, level="CRITICAL", dag_id=dag_id, alert_type="SLA_MISSED")


def alert_dag_success(context: dict[str, Any]) -> None:
    """DAG-level callback triggered when DAG Run completes successfully."""
    ctx = _extract_dag_context(context)
    _record_dag_audit(
        **{k: ctx[k] for k in _DAG_AUDIT_KEYS},
        state="SUCCESS",
        duration_seconds=ctx["duration"],
        error_message=None,
    )


def alert_dag_failure(context: dict[str, Any]) -> None:
    """DAG-level callback triggered when DAG Run fails."""
    ctx = _extract_dag_context(context)
    dag_run = ctx["dag_run"]

    failed_tasks: list[str] = []
    if dag_run:
        try:
            failed_tasks = [t.task_id for t in dag_run.get_task_instances(state="failed")]
        except Exception:
            pass

    reason = context.get("reason")
    error_summary = (
        f"Failed tasks: {', '.join(failed_tasks)}"
        if failed_tasks
        else str(reason or "DAG Run marked as failed")
    )

    _record_dag_audit(
        **{k: ctx[k] for k in _DAG_AUDIT_KEYS},
        state="FAILED",
        duration_seconds=ctx["duration"],
        error_message=error_summary[:500],
    )

    duration = ctx["duration"]
    alert_msg = (
        f"DAG thất bại: {ctx['dag_id']}\n"
        f"Run ID: {ctx['run_id']}\n"
        + (f"Thời gian chạy: {duration:.1f} giây\n" if duration is not None else "")
        + f"Nguyên nhân: {error_summary}"
    )
    _send_alert(
        alert_msg, level="ERROR", dag_id=ctx["dag_id"],
        run_id=ctx["run_id"], alert_type="DAG_FAILURE",
    )
