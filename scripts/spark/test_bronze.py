"""Comprehensive unit test suite for the Bronze layer ingestion modules."""

from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
import json
import os
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

SPARK_DIR = os.path.dirname(os.path.abspath(__file__))
if SPARK_DIR not in sys.path:
    sys.path.insert(0, SPARK_DIR)

if "psycopg" not in sys.modules:
    try:
        import psycopg  # noqa: F401
    except ImportError:
        _fake_psycopg = ModuleType("psycopg")
        _fake_psycopg.connect = MagicMock()
        sys.modules["psycopg"] = _fake_psycopg

from bronze import bronze_utils, evn, http_client, hydro, ingest_bronze, nsmo_load, nsmo_power, open_meteo


def _patch_db(watermark=None):
    stack = ExitStack()
    control = SimpleNamespace(
        get_watermark=stack.enter_context(patch.object(bronze_utils, "get_watermark", return_value=watermark)),
        update_watermark=stack.enter_context(patch.object(bronze_utils, "update_watermark")),
    )
    audit = SimpleNamespace(
        start_ingestion_log=stack.enter_context(patch.object(bronze_utils, "start_ingestion_log")),
        finish_ingestion_log=stack.enter_context(patch.object(bronze_utils, "finish_ingestion_log")),
    )
    return stack, control, audit


# ---------------------------------------------------------------------------
# 1. http_client tests
# ---------------------------------------------------------------------------

def test_parse_retry_after():
    assert http_client.parse_retry_after(None) is None
    assert http_client.parse_retry_after("12.5") == pytest.approx(12.5)
    assert http_client.parse_retry_after("-5") == 0.0
    assert http_client.parse_retry_after("-5", strict=True) == -5.0
    assert http_client.parse_retry_after("not-a-date") is None

    with pytest.raises(RuntimeError, match="INVALID_RETRY_AFTER"):
        http_client.parse_retry_after("not-a-date", strict=True)

    future_dt = datetime.now(timezone.utc) + timedelta(seconds=20)
    parsed = http_client.parse_retry_after(future_dt.strftime("%a, %d %b %Y %H:%M:%S GMT"))
    assert parsed is not None and 10.0 <= parsed <= 25.0


def test_validate_payload_common():
    assert http_client.validate_payload_common("") == (False, "PAYLOAD_EMPTY")
    assert http_client.validate_payload_common("short") == (False, "PAYLOAD_EMPTY")
    assert http_client.validate_payload_common("<html>Just a moment... Cloudflare challenge " + "x" * 50 + "</html>") == (
        False, "CAPTCHA_PAGE",
    )
    assert http_client.validate_payload_common("<html>Hệ thống đang bảo trì định kỳ " + "x" * 50 + "</html>") == (
        False, "MAINTENANCE_PAGE",
    )
    assert http_client.validate_payload_common("<html><body>Normal page content " + "x" * 50 + "</body></html>") == (
        True, None,
    )
    assert http_client.validate_payload_common(
        "<html><body>Unexpected HTML page " + "x" * 50 + "</body></html>", expect_json=True
    ) == (False, "HTML_RESPONSE_EXPECTED_JSON")
    assert http_client.validate_payload_common('{"data": "' + "x" * 60 + '"}', expect_json=True) == (True, None)


# ---------------------------------------------------------------------------
# 2. bronze_utils tests
# ---------------------------------------------------------------------------

def test_build_bronze_record_matches_schema():
    ts = datetime(2026, 10, 15, 5, 0, tzinfo=timezone.utc)
    rec = bronze_utils.build_bronze_record(
        batch_id="20261015050000",
        index=7,
        source_name="evn",
        source_url="https://www.evn.com.vn/test",
        source_data_date="2026-10-14",
        ingestion_timestamp=ts,
        ingest_date="2026-10-15",
        raw="<html>ok</html>",
    )
    schema_fields = [f.name for f in bronze_utils.BRONZE_RAW_SCHEMA.fields]
    assert list(rec.keys()) == schema_fields
    assert rec["bronze_key"] == "20261015050000_7"

    padded = bronze_utils.build_bronze_record(
        batch_id="20261015050000",
        index=7,
        key_padding=6,
        source_name="open-meteo",
        source_url="https://archive-api.open-meteo.com",
        source_data_start_date="2026-10-01",
        source_data_end_date="2026-10-14",
        ingestion_timestamp=ts,
        ingest_date="2026-10-15",
        raw="{}",
    )
    assert padded["bronze_key"] == "20261015050000_000007"
    assert padded["source_data_date"] is None


def test_resolve_run_context_modes_and_validation():
    stack, _, _ = _patch_db(watermark=date(2026, 10, 10))
    with stack:
        ctx = bronze_utils.resolve_run_context(dataset_name="evn_hydro", run_mode="incremental")
        assert ctx.start_date == date(2026, 10, 11)
        assert ctx.watermark == date(2026, 10, 10)

        ctx_evn = bronze_utils.resolve_run_context(
            dataset_name="evn", run_mode="incremental", compute_incremental_range=False
        )
        assert ctx_evn.start_date is None and ctx_evn.end_date is None and ctx_evn.watermark == date(2026, 10, 10)

        ctx_bf = bronze_utils.resolve_run_context(
            dataset_name="evn_hydro", run_mode="backfill", start_date="2026-09-01", end_date="2026-09-05"
        )
        assert ctx_bf.start_date == date(2026, 9, 1) and ctx_bf.end_date == date(2026, 9, 5)
        assert ctx_bf.watermark is None

        with pytest.raises(ValueError, match="Unsupported run mode"):
            bronze_utils.resolve_run_context(dataset_name="evn", run_mode="invalid")
        with pytest.raises(ValueError, match="Backfill requires"):
            bronze_utils.resolve_run_context(dataset_name="evn", run_mode="backfill", start_date="2026-09-01")
        with pytest.raises(ValueError, match="start_date must be less"):
            bronze_utils.resolve_run_context(
                dataset_name="evn", run_mode="backfill", start_date="2026-09-10", end_date="2026-09-01"
            )


def test_run_bronze_ingestion_lifecycle_cases():
    # Case 1: up-to-date incremental -> skips crawl & Spark
    today = datetime.now(bronze_utils.VN_TZ).date()
    stack, _, audit = _patch_db(watermark=today)
    crawl_fn = MagicMock()
    with stack, patch.object(bronze_utils, "create_spark_session") as mock_spark:
        bronze_utils.run_bronze_ingestion(
            app_name="test_app", dataset_name="evn_hydro", table_name="nessie.bronze.evn_hydro", crawl_fn=crawl_fn
        )
    crawl_fn.assert_not_called()
    mock_spark.assert_not_called()
    assert audit.finish_ingestion_log.call_args.kwargs["status"] == "SUCCESS"

    # Case 2: backfill success -> does NOT update watermark, calls pre_write_hook, stops Spark
    stack2, _, audit2 = _patch_db(watermark=None)
    fake_spark = MagicMock()
    pre_hook = MagicMock()

    def _ok_crawl(ctx):
        return bronze_utils.CrawlResult(
            records=[
                bronze_utils.build_bronze_record(
                    batch_id=ctx.batch_id, index=1, source_name="test", source_url="http://t",
                    source_data_date="2026-10-01", ingestion_timestamp=ctx.ingestion_timestamp,
                    ingest_date=ctx.ingest_date, raw="payload",
                )
            ]
        )

    with stack2, \
         patch.object(bronze_utils, "create_spark_session", return_value=fake_spark), \
         patch.object(bronze_utils, "write_raw_bronze", return_value=True) as mock_write:
        bronze_utils.run_bronze_ingestion(
            app_name="test_app", dataset_name="open-meteo", audit_dataset_name="open_meteo",
            table_name="nessie.bronze.open_meteo", crawl_fn=_ok_crawl,
            run_mode="backfill", start_date="2026-10-01", end_date="2026-10-01",
            pre_write_hook=pre_hook,
        )
    pre_hook.assert_called_once_with(fake_spark)
    assert mock_write.call_args.kwargs["update_watermark_after_write"] is False
    assert mock_write.call_args.kwargs["dataset_name"] == "open-meteo"
    fake_spark.stop.assert_called_once()
    assert audit2.finish_ingestion_log.call_args.kwargs["dataset_name"] == "open_meteo"
    assert audit2.finish_ingestion_log.call_args.kwargs["records_written"] == 1

    # Case 3: partial ingestion with raise_on_partial=True (NSMO Load behavior) -> writes, raises, keeps written count
    stack3, _, audit3 = _patch_db(watermark=None)
    fake_spark3 = MagicMock()

    def _partial_crawl(ctx):
        return bronze_utils.CrawlResult(
            records=[
                bronze_utils.build_bronze_record(
                    batch_id=ctx.batch_id, index=1, source_name="nsmo", source_url="http://t",
                    source_data_date="2026-10-01", ingestion_timestamp=ctx.ingestion_timestamp,
                    ingest_date=ctx.ingest_date, raw="{}",
                )
            ],
            failed_items=[(date(2026, 10, 2), "EMPTY_DATA")],
        )

    with stack3, \
         patch.object(bronze_utils, "create_spark_session", return_value=fake_spark3), \
         patch.object(bronze_utils, "write_raw_bronze", return_value=True):
        with pytest.raises(RuntimeError, match="partial ingestion"):
            bronze_utils.run_bronze_ingestion(
                app_name="ingest_nsmo_load", dataset_name="nsmo_load", table_name="nessie.bronze.nsmo_load",
                crawl_fn=_partial_crawl, run_mode="backfill", start_date="2026-10-01", end_date="2026-10-02",
                raise_on_partial=True,
            )
    assert audit3.finish_ingestion_log.call_args.kwargs["status"] == "FAILED"
    assert audit3.finish_ingestion_log.call_args.kwargs["records_written"] == 1
    assert audit3.finish_ingestion_log.call_args.kwargs["records_rejected"] == 1
    fake_spark3.stop.assert_called_once()


# ---------------------------------------------------------------------------
# 3. Source-specific Bronze tests (EVN, Hydro, NSMO Load, Open-Meteo, NSMO Power)
# ---------------------------------------------------------------------------

def test_evn_date_parsing_and_main():
    assert evn._extract_source_data_date_from_url(".../ngay-15102026-123") == date(2026, 10, 15)
    assert evn._extract_source_data_date_from_url(".../ngay-5102026-123") == date(2026, 10, 5)
    assert evn._extract_source_data_date_from_url(".../ngay-582026-123") == date(2026, 8, 5)
    assert evn._extract_source_data_date_from_url(".../no-date") is None

    stack, _, audit = _patch_db(watermark=date(2026, 10, 10))
    fake_session = MagicMock()
    fake_session.__enter__.return_value = fake_session
    with stack, \
         patch.object(evn, "create_legacy_tls_session", return_value=fake_session), \
         patch.object(evn, "_crawl_listing_pages", return_value=set()):
        evn.main(run_mode="incremental")
    fake_session.__exit__.assert_called_once()
    assert audit.finish_ingestion_log.call_args.kwargs["status"] == "SUCCESS"


def test_hydro_validator_and_td_param():
    assert hydro._build_end_of_day_td_param(date(2026, 5, 9)) == "09/05/2026 23:00"
    assert hydro._validate_hydro_payload("<html>Server Error in '/' Application " + "x" * 50 + "</html>") == (
        False, "SERVER_ERROR_PAGE",
    )
    assert hydro._validate_hydro_payload("<html><body>No table content here " + "x" * 50 + "</body></html>") == (
        False, "NO_DATA_TABLE",
    )
    assert hydro._validate_hydro_payload("<html><body><table><tr><td>Hydro data " + "x" * 50 + "</td></tr></table></body></html>") == (
        True, None,
    )


def test_nsmo_load_validator():
    assert nsmo_load._validate_nsmo_payload(json.dumps({"success": False, "error": {"message": "Bad"}, "pad": "x" * 50}))[0] is False
    assert nsmo_load._validate_nsmo_payload(json.dumps({"success": True, "result": {"status": True, "data": {"phuTais": []}}, "pad": "x" * 50})) == (
        False, "EMPTY_PHUTAIS",
    )
    valid = json.dumps({"success": True, "result": {"status": True, "data": {"phuTais": [{"a": 1}]}, "pad": "x" * 50}})
    assert nsmo_load._validate_nsmo_payload(valid) == (True, None)


def test_open_meteo_validator_and_window_crawling():
    assert open_meteo._validate_open_meteo_payload(json.dumps({"error": True, "reason": "Limit", "pad": "x" * 50})) == (
        False, "API_ERROR: Limit",
    )
    valid_json = json.dumps({"hourly": {"time": ["2026-10-01T00:00"], "temperature_2m": [28.0]}, "pad": "x" * 40})
    fake_resp = SimpleNamespace(status_code=200, text=valid_json, url="https://archive-api.open-meteo.com/v1/archive?ok", headers={}, raise_for_status=lambda: None)

    with patch("bronze.open_meteo.requests.Session.get", return_value=fake_resp):
        records, failed, last_end = open_meteo._crawl_open_meteo_dates(
            start_date=date(2026, 10, 1),
            end_date=date(2026, 10, 20),
            ingestion_timestamp=datetime(2026, 10, 21, 0, 0, tzinfo=timezone.utc),
            ingest_date="2026-10-21",
            batch_id="20261021000000",
        )
    assert not failed
    assert len(records) == 2
    assert records[0]["bronze_key"] == "20261021000000_000001"
    assert records[1]["bronze_key"] == "20261021000000_000002"
    assert records[0]["source_data_start_date"] == "2026-10-01"
    assert records[0]["source_data_end_date"] == "2026-10-14"
    assert records[1]["source_data_start_date"] == "2026-10-15"
    assert records[1]["source_data_end_date"] == "2026-10-20"
    assert last_end == date(2026, 10, 20)


def test_nsmo_power_payload_and_watermark_contract():
    valid = json.dumps({"success": True, "result": {"status": True, "data": [
        {"tenDuLieu": "Thủy điện", "congSuat": {"2026-10-01T01:00:00": 100.5}},
    ]}})
    sources, error_reason = nsmo_power._validate_nsmo_power_payload(valid)
    assert error_reason is None and sources == ["Thủy điện"]

    _, bad_status = nsmo_power._validate_nsmo_power_payload(
        json.dumps({"success": True, "result": {"status": False, "data": []}})
    )
    assert bad_status == "API_STATUS_INVALID"

    _, html_maintenance = nsmo_power._validate_nsmo_power_payload("<html><body>Hệ thống đang bảo trì</body></html>")
    assert html_maintenance == "MAINTENANCE_PAGE"

    # Verify strict Retry-After budget rejection in _fetch_nsmo_power
    resp_429 = SimpleNamespace(status_code=429, text="{}", headers={"Retry-After": "999"}, raise_for_status=lambda: None)
    session = SimpleNamespace(get=lambda *a, **kw: resp_429)
    with pytest.raises(RuntimeError, match="RETRY_AFTER_OUTSIDE_BUDGET"):
        nsmo_power._fetch_nsmo_power(session, date(2026, 10, 1))

    # Verify main() records start/finish audit logs on NO_DATA incremental run
    today_vn = datetime.now(nsmo_power.VN_TZ).date()
    with patch.object(nsmo_power, "get_watermark", return_value=today_vn), \
         patch.object(nsmo_power, "start_ingestion_log") as start_log, \
         patch.object(nsmo_power, "finish_ingestion_log") as finish_log:
        nsmo_power.main(run_mode="incremental")
    start_log.assert_called_once()
    assert finish_log.call_args.kwargs["status"] == "NO_DATA"
    assert finish_log.call_args.kwargs["dataset_name"] == nsmo_power.DATASET_NAME


def test_ingest_bronze_cli_dispatch():
    mock_fn = MagicMock()
    with patch.dict(ingest_bronze.INGESTIONS, {"evn": mock_fn}), \
         patch.object(sys, "argv", ["ingest_bronze.py", "evn", "--run-mode", "incremental", "--start-date", "None", "--end-date", ""]):
        ingest_bronze.main()
    mock_fn.assert_called_once_with(run_mode="incremental", start_date=None, end_date=None)
