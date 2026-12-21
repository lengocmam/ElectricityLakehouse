"""Unit tests for Airflow monitoring plugin, DAG callback wiring, and control DB schema."""
import ast
from datetime import date, datetime, timezone
import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
PLUGINS_DIR = os.path.join(REPO_ROOT, "airflow", "plugins")
if PLUGINS_DIR not in sys.path:
    sys.path.insert(0, PLUGINS_DIR)

import monitoring


class FakeCursor:
    def __init__(self, fetchone_results=None, fetchall_results=None, fail_on_substring=None):
        self.executed = []
        self._fetchone_results = list(fetchone_results or [])
        self._fetchall_results = list(fetchall_results or [])
        self._fail_on_substring = fail_on_substring

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params=None):
        if self._fail_on_substring and self._fail_on_substring in sql:
            raise RuntimeError("Simulated DB error")
        self.executed.append((sql, params))

    def fetchone(self):
        return self._fetchone_results.pop(0) if self._fetchone_results else None

    def fetchall(self):
        return self._fetchall_results.pop(0) if self._fetchall_results else []


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


def _make_task_context(
    dag_id="electricity_lakehouse_pipeline",
    task_id="silver_processing.silver_power_daily",
    run_id="manual__2026-10-15T12:00:00",
    try_number=1,
    duration=42.5,
    params=None,
    logical_date=datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc),
    exception=None,
):
    ti = SimpleNamespace(
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        try_number=try_number,
        start_date=datetime(2026, 10, 15, 12, 0, 0, tzinfo=timezone.utc),
        end_date=datetime(2026, 10, 15, 12, 0, 42, tzinfo=timezone.utc),
        duration=duration,
        log_url="http://airflow:8080/log/123",
    )
    return {
        "dag": SimpleNamespace(dag_id=dag_id),
        "task": SimpleNamespace(retries=2),
        "task_instance": ti,
        "run_id": run_id,
        "logical_date": logical_date,
        "params": params if params is not None else {},
        "exception": exception,
    }


def test_registries_complete_and_consistent():
    assert len(monitoring.TASK_DATASET_MAP) == 20
    assert set(monitoring.TASK_DATASET_MAP) == set(monitoring.LINEAGE_REGISTRY)

    assert monitoring.LINEAGE_REGISTRY["silver_processing.silver_power_daily"] == [
        ("nessie.bronze.evn", "BRONZE", "nessie.silver.power_daily", "SILVER", "silver/write_silver.py:power_daily"),
        ("nessie.bronze.evn", "BRONZE", "nessie.silver.power_daily_reject", "SILVER", "silver/write_silver.py:power_daily_reject"),
    ]
    assert len(monitoring.LINEAGE_REGISTRY["gold_processing.gold_dimensions"]) == 7
    assert monitoring.LINEAGE_REGISTRY["gold_processing.gold_dimensions"][0] == (
        "nessie.silver.hydro", "SILVER", "nessie.gold.dim_plant", "GOLD", "gold/write_gold.py:dim_plant"
    )
    assert monitoring.LINEAGE_REGISTRY["gold_processing.gold_load_hourly"] == [
        ("nessie.silver.load", "SILVER", "nessie.gold.fact_load_hourly", "GOLD", "gold/write_gold.py:fact_load_hourly"),
    ]
    assert len(monitoring.NSMO_TASKS) == 5


def test_helper_normalizers_and_sanitizer():
    assert monitoring._clean_param_val(None) is None
    assert monitoring._clean_param_val("None") is None
    assert monitoring._clean_param_val("  null ") is None
    assert monitoring._clean_param_val("") is None
    assert monitoring._clean_param_val("backfill") == "backfill"

    assert monitoring._to_float(10) == 10.0
    assert monitoring._to_float(3.5) == 3.5
    assert monitoring._to_float(True) is None
    assert monitoring._to_float("10") is None
    assert monitoring._to_float(None) is None

    assert monitoring._lookup_by_task_id(monitoring.TASK_DATASET_MAP, "bronze_ingestion.ingest_evn") == "evn"
    assert monitoring._lookup_by_task_id({"ingest_evn": "evn"}, "bronze_ingestion.ingest_evn") == "evn"
    assert monitoring._lookup_by_task_id(monitoring.TASK_DATASET_MAP, "unknown.task") is None

    raw = "Failed password=supersecret token='abc123' https://api.telegram.org/bot123456:AA_xyz-9/sendMessage"
    clean = monitoring._sanitize_message(raw)
    assert "supersecret" not in clean
    assert "abc123" not in clean
    assert "AA_xyz-9" not in clean
    assert "password=***" in clean
    assert "bot***:***" in clean


def test_extract_contexts_edge_cases():
    ctx = monitoring._extract_task_context(
        _make_task_context(params={"run_mode": "None", "start_date": "null", "end_date": ""}),
        default_mode="incremental",
    )
    assert ctx["mode"] == "incremental"
    assert ctx["start_date"] == date(2026, 10, 15)
    assert ctx["end_date"] == date(2026, 10, 15)
    assert ctx["dataset_name"] == "power_daily"

    dag_ctx = monitoring._extract_dag_context({"dag": SimpleNamespace(dag_id="my_dag"), "run_id": "r1"})
    assert dag_ctx["dag_id"] == "my_dag"
    assert dag_ctx["run_id"] == "r1"
    assert dag_ctx["end_time"] is not None
    assert dag_ctx["duration"] is None


def test_db_cursor_lifecycle():
    with patch.object(monitoring, "_get_db_connection", return_value=None):
        with monitoring._db_cursor() as cur:
            assert cur is None

    fake_cur = FakeCursor()
    fake_conn = FakeConnection(fake_cur)
    with patch.object(monitoring, "_get_db_connection", return_value=fake_conn):
        with pytest.raises(ValueError):
            with monitoring._db_cursor() as cur:
                assert cur is fake_cur
                raise ValueError("boom")
    assert fake_conn.closed is True


def test_duration_anomaly_detection():
    # Fewer than 3 historical runs -> never anomaly
    cur_few = FakeCursor(fetchall_results=[[(10.0,), (12.0,)]])
    with patch.object(monitoring, "_get_db_connection", return_value=FakeConnection(cur_few)):
        is_anom, reason, mean = monitoring._check_duration_anomaly("t1", "d1", 500.0)
        assert is_anom is False
        assert reason is None
        assert mean == pytest.approx(11.0)

    # Normal duration within threshold
    cur_ok = FakeCursor(fetchall_results=[[(30.0,), (32.0,), (28.0,), (30.0,)]])
    with patch.object(monitoring, "_get_db_connection", return_value=FakeConnection(cur_ok)):
        is_anom, reason, mean = monitoring._check_duration_anomaly("t1", "d1", 45.0)
        assert is_anom is False
        assert reason is None
        assert mean == pytest.approx(30.0)

    # Spike exceeding max(mean + 2.5*std, 2*mean, 60)
    cur_spike = FakeCursor(fetchall_results=[[(30.0,), (32.0,), (28.0,), (30.0,)]])
    with patch.object(monitoring, "_get_db_connection", return_value=FakeConnection(cur_spike)):
        is_anom, reason, mean = monitoring._check_duration_anomaly("t1", "d1", 95.0)
        assert is_anom is True
        assert "exceeded threshold" in reason
        assert mean == pytest.approx(30.0)


def test_record_task_start_failure_and_retry_callbacks():
    cur_start = FakeCursor()
    with patch.object(monitoring, "_get_db_connection", return_value=FakeConnection(cur_start)):
        monitoring.record_task_start_audit(_make_task_context())
    assert len(cur_start.executed) == 1
    assert cur_start.executed[0][1][8] == "RUNNING"
    assert cur_start.executed[0][1][17] == "incremental"

    with patch.object(monitoring, "_record_task_audit") as mock_audit, \
         patch.object(monitoring, "_send_alert") as mock_alert:
        monitoring.alert_task_failure(_make_task_context(exception=RuntimeError("Spark OOM")))
    assert mock_audit.call_args.kwargs["state"] == "FAILED"
    assert "Spark OOM" in mock_audit.call_args.kwargs["error_message"]
    assert mock_alert.call_args.kwargs["alert_type"] == "TASK_FAILURE"
    assert mock_alert.call_args.kwargs["dataset_name"] == "power_daily"

    with patch.object(monitoring, "_record_task_audit") as mock_audit, \
         patch.object(monitoring, "_send_alert") as mock_alert:
        monitoring.alert_task_retry(_make_task_context(exception=TimeoutError("API timeout")))
    assert mock_audit.call_args.kwargs["state"] == "UP_FOR_RETRY"
    assert mock_alert.call_args.kwargs["alert_type"] == "TASK_RETRY"
    assert mock_alert.call_args.kwargs["dataset_name"] == "power_daily"


def test_check_duration_anomaly_and_audit_nsmo_and_lineage():
    # NSMO task with NO_DATA and 0 rows -> preserves NO_DATA and skips lineage
    cur_select = FakeCursor(fetchone_results=[("NO_DATA", 0, 0)])
    cur_lineage = FakeCursor()
    conns = [FakeConnection(cur_select), FakeConnection(cur_lineage)]

    ctx = _make_task_context(task_id="silver_processing.silver_load", duration=15.0)
    with patch.object(monitoring, "_get_db_connection", side_effect=conns), \
         patch.object(monitoring, "_check_duration_anomaly", return_value=(False, None, 14.0)), \
         patch.object(monitoring, "_record_task_audit") as mock_audit:
        monitoring.check_duration_anomaly_and_audit(ctx)

    assert mock_audit.call_args.kwargs["state"] == "NO_DATA"
    assert cur_lineage.executed == []

    # NSMO task with written rows > 0 and rejected == 0 -> only main lineage inserted
    cur_select2 = FakeCursor(fetchone_results=[("RUNNING", 500, 0)])
    cur_lineage2 = FakeCursor()
    conns2 = [FakeConnection(cur_select2), FakeConnection(cur_lineage2)]
    with patch.object(monitoring, "_get_db_connection", side_effect=conns2), \
         patch.object(monitoring, "_check_duration_anomaly", return_value=(True, "Slow run", 10.0)), \
         patch.object(monitoring, "_record_task_audit") as mock_audit2, \
         patch.object(monitoring, "_send_alert") as mock_alert:
        monitoring.check_duration_anomaly_and_audit(ctx)

    assert mock_audit2.call_args.kwargs["state"] == "SUCCESS"
    assert len(cur_lineage2.executed) == 1
    assert cur_lineage2.executed[0][1][5] == "nessie.silver.load"
    assert mock_alert.call_args.kwargs["alert_type"] == "DURATION_ANOMALY"


def test_send_alert_channels_and_token_redaction(monkeypatch):
    # Case 1: no notification channels configured
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)

    cur_ins = FakeCursor(fetchone_results=[(42,)])
    cur_upd = FakeCursor()
    with patch.object(monitoring, "_get_db_connection", side_effect=[FakeConnection(cur_ins), FakeConnection(cur_upd)]):
        monitoring._send_alert("Test alert", level="ERROR", dag_id="d1", alert_type="TASK_FAILURE")
    assert cur_upd.executed[0][1] == ("NOT_CONFIGURED", None, 42)

    # Case 2: Telegram fails with bot token in error string -> redacted before DB update
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "999999:SECRET_TOKEN_XYZ")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "12345")
    cur_ins2 = FakeCursor(fetchone_results=[(43,)])
    cur_upd2 = FakeCursor()
    with patch.object(monitoring, "_get_db_connection", side_effect=[FakeConnection(cur_ins2), FakeConnection(cur_upd2)]), \
         patch.object(monitoring, "_post_json", side_effect=RuntimeError("HTTPError on bot999999:SECRET_TOKEN_XYZ")):
        monitoring._send_alert("Test fail", level="ERROR", dag_id="d1", alert_type="TASK_FAILURE")
    status, err, alert_id = cur_upd2.executed[0][1]
    assert status == "FAILED"
    assert alert_id == 43
    assert "SECRET_TOKEN_XYZ" not in err
    assert "bot***:***" in err

    # Case 3: Webhook succeeds
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://hooks.example.test/alert")
    cur_ins3 = FakeCursor(fetchone_results=[(44,)])
    cur_upd3 = FakeCursor()
    with patch.object(monitoring, "_get_db_connection", side_effect=[FakeConnection(cur_ins3), FakeConnection(cur_upd3)]), \
         patch.object(monitoring, "_post_json", return_value=200) as mock_post:
        monitoring._send_alert("Webhook msg", level="WARNING", dag_id="d1", alert_type="TASK_RETRY")
    assert mock_post.call_count == 1
    assert cur_upd3.executed[0][1] == ("SENT", None, 44)


def test_dag_and_sla_callbacks():
    with patch.object(monitoring, "_send_alert") as mock_alert:
        monitoring.alert_sla_miss(
            SimpleNamespace(dag_id="electricity_lakehouse_pipeline"),
            [],
            [SimpleNamespace(task_id="bronze_ingestion.ingest_evn")],
            [],
            [],
        )
    assert mock_alert.call_args.kwargs["level"] == "CRITICAL"
    assert mock_alert.call_args.kwargs["alert_type"] == "SLA_MISSED"

    dag_run = SimpleNamespace(
        dag_id="electricity_lakehouse_pipeline",
        run_id="scheduled__2026-10-15",
        logical_date=datetime(2026, 10, 15, 12, 0, tzinfo=timezone.utc),
        run_type="scheduled",
        start_date=datetime(2026, 10, 15, 12, 0, 0, tzinfo=timezone.utc),
        end_date=datetime(2026, 10, 15, 12, 5, 0, tzinfo=timezone.utc),
        get_task_instances=MagicMock(return_value=[SimpleNamespace(task_id="silver_processing.silver_hydro")]),
    )
    ctx = {"dag": SimpleNamespace(dag_id="electricity_lakehouse_pipeline"), "dag_run": dag_run}

    with patch.object(monitoring, "_record_dag_audit") as mock_dag_audit:
        monitoring.alert_dag_success(ctx)
    assert mock_dag_audit.call_args.kwargs["state"] == "SUCCESS"
    assert mock_dag_audit.call_args.kwargs["duration_seconds"] == pytest.approx(300.0)

    with patch.object(monitoring, "_record_dag_audit") as mock_dag_audit, \
         patch.object(monitoring, "_send_alert") as mock_alert:
        monitoring.alert_dag_failure(ctx)
    assert mock_dag_audit.call_args.kwargs["state"] == "FAILED"
    assert "silver_processing.silver_hydro" in mock_dag_audit.call_args.kwargs["error_message"]
    assert mock_alert.call_args.kwargs["alert_type"] == "DAG_FAILURE"


def test_dags_syntax_and_monitoring_imports():
    dag_files = [
        os.path.join(REPO_ROOT, "airflow", "dags", "medallion_pipeline_dag.py"),
        os.path.join(REPO_ROOT, "airflow", "dags", "lakehouse_maintenance_and_backup_dag.py"),
    ]
    for path in dag_files:
        with open(path, encoding="utf-8") as fh:
            source = fh.read()
        tree = ast.parse(source, filename=path)

        assert "init_audit_table" not in source
        assert "_init_monitoring_tables" not in source

        imported_from_monitoring = []
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module == "monitoring":
                imported_from_monitoring.extend(alias.name for alias in node.names)

        assert imported_from_monitoring, f"No monitoring imports found in {path}"
        for name in imported_from_monitoring:
            assert hasattr(monitoring, name), f"Missing symbol {name} in monitoring.py"
            assert callable(getattr(monitoring, name)), f"Symbol {name} is not callable"


def test_postgres_init_script_is_schema_ssot():
    init_path = os.path.join(REPO_ROOT, "infra", "postgres", "init", "01-init-databases.sh")
    raw = open(init_path, "rb").read()
    assert b"\r\n" not in raw, "01-init-databases.sh must use LF line endings for Linux container execution"

    text = raw.decode("utf-8")
    for table in (
        "pipeline_watermark",
        "pipeline_task_audit",
        "pipeline_dag_audit",
        "alert_event",
        "data_lineage",
        "gold_silver_snapshot_checkpoint",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in text
        assert f"ALTER TABLE {table} OWNER TO lakehouse_control;" in text

    assert "CREATE OR REPLACE VIEW v_incomplete_task_audits AS" in text
    assert "DROP VIEW IF EXISTS v_incomplete_task_audits;" not in text
