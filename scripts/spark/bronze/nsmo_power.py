"""Bronze ingestion for NSMO BCSX power generation reports."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from functools import partial
import json
import math
from queue import Queue
import random
import time
from typing import Any

import requests
import urllib3

from bronze.bronze_utils import (
    BRONZE_NAMESPACE,
    START_DATE_DEFAULT,
    VN_TZ,
    build_bronze_record,
    configure_utf8_stdout,
    parse_iso_date,
    write_raw_bronze,
)
from bronze.control import get_watermark
from bronze.http_client import (
    DEFAULT_BROWSER_HEADERS,
    parse_retry_after,
    validate_payload_common,
)
from utils.audit import finish_ingestion_log, start_ingestion_log
from utils.logging import create_logger
from utils.spark import create_spark_session

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logger = create_logger(__name__)

BASE_URL = "https://www.nsmo.vn"
API_PATH = "/api/services/app/Dashboard/GetTongHopCongSuatBcsxTheoLoaiHinh"
SOURCE_NAME = "nsmo"
DATASET_NAME = "nsmo_power"
NAMESPACE = BRONZE_NAMESPACE
TABLE_NAME = f"{BRONZE_NAMESPACE}.nsmo_power"

HEADERS = {
    "User-Agent": DEFAULT_BROWSER_HEADERS["User-Agent"],
    "Accept": "application/json, text/plain, */*",
}

EXPECTED_SOURCES = frozenset({
    "Thủy điện",
    "Nhiệt điện than",
    "Tuabin khí (DO)",
    "Tuabin khí (GAS)",
    "Nhiệt điện dầu DO",
    "Nhiệt điện dầu FO",
    "Sinh khối",
    "Gió",
    "Mặt trời farm",
    "ĐMTMN (ĐC)",
    "Mua TQ",
    "Nhiệt điện khác",
})

FETCH_WORKERS = 8
WRITE_BATCH_DAYS = 128
MAX_RETRIES = 3
MAX_RETRY_AFTER_SECONDS = 30


def _create_nsmo_power_session() -> requests.Session:
    """Create a requests session for NSMO power API with SSL verification disabled."""
    session = requests.Session()
    session.headers.update(HEADERS)
    session.verify = False
    return session


def _validate_nsmo_power_payload(text: str) -> tuple[list[str], str | None]:
    """Validate NSMO power API JSON envelope and return observed power source names."""
    is_valid, common_reason = validate_payload_common(text, expect_json=True, min_length=1)
    if not is_valid:
        return [], common_reason

    try:
        payload = json.loads(text)
    except (TypeError, ValueError) as exc:
        return [], f"INVALID_JSON:{exc}"

    if not isinstance(payload, dict):
        return [], "API_ENVELOPE_INVALID"
    if payload.get("success") is False:
        return [], "API_ENVELOPE_ERROR"

    result = payload.get("result")
    if not isinstance(result, dict):
        return [], "API_RESULT_INVALID"
    if result.get("status") is not True:
        return [], "API_STATUS_INVALID"

    data = result.get("data")
    if not isinstance(data, list) or not data:
        return [], "REPORT_DATA_INVALID"

    sources = [
        item["tenDuLieu"]
        for item in data
        if isinstance(item, dict) and isinstance(item.get("tenDuLieu"), str) and item["tenDuLieu"].strip()
    ]
    return sources, None


def _format_response_details(response: requests.Response) -> str:
    """Bound diagnostic output without logging the full report body or headers."""
    details: dict[str, Any] = {"http_status": response.status_code}
    try:
        payload = json.loads(response.text)
    except (TypeError, ValueError):
        details["body_format"] = "non-JSON"
    else:
        if isinstance(payload, dict):
            details["success"] = payload.get("success")
            result = payload.get("result")
            details["result_type"] = type(result).__name__
            if isinstance(result, dict):
                details["status"] = result.get("status")
                details["message"] = result.get("message")
            error = payload.get("error")
            if isinstance(error, dict):
                details["error_message"] = error.get("message")
    return json.dumps(details, ensure_ascii=True, default=str)[:1000]


def _fetch_nsmo_power(session: requests.Session, data_date: date) -> requests.Response:
    """Fetch one daily NSMO power report with bounded retries and Retry-After handling."""
    url = f"{BASE_URL}{API_PATH}"
    for attempt in range(MAX_RETRIES):
        try:
            response = session.get(url, params={"ngay": data_date.isoformat()}, timeout=(10, 30))
            if response.status_code == 429 or response.status_code >= 500:
                logger.warning(
                    "NSMO power %s attempt %d/%d: %s",
                    data_date, attempt + 1, MAX_RETRIES, _format_response_details(response),
                )
                if attempt == MAX_RETRIES - 1:
                    response.raise_for_status()
                parsed_wait = parse_retry_after(response.headers.get("Retry-After"), strict=True)
                wait_seconds = min(2 ** attempt, 8) if parsed_wait is None else parsed_wait
                if not math.isfinite(wait_seconds) or wait_seconds < 0 or wait_seconds > MAX_RETRY_AFTER_SECONDS:
                    raise RuntimeError(f"RETRY_AFTER_OUTSIDE_BUDGET:{wait_seconds}")
                time.sleep(wait_seconds + random.uniform(0, 0.25))
                continue

            response.raise_for_status()
            _, error_reason = _validate_nsmo_power_payload(response.text)
            if error_reason:
                logger.warning(
                    "NSMO power %s attempt %d/%d: %s; %s",
                    data_date, attempt + 1, MAX_RETRIES, error_reason, _format_response_details(response),
                )
                if error_reason in {"API_STATUS_INVALID", "API_ENVELOPE_ERROR"} and attempt < MAX_RETRIES - 1:
                    time.sleep(min(2 ** attempt, 8) + random.uniform(0, 0.25))
                    continue
            return response
        except (requests.Timeout, requests.ConnectionError) as exc:
            logger.warning("NSMO power %s attempt %d/%d: %s", data_date, attempt + 1, MAX_RETRIES, exc)
            if attempt == MAX_RETRIES - 1:
                raise
            time.sleep(min(2 ** attempt, 8) + random.uniform(0, 0.25))

    raise RuntimeError("HTTP_RETRY_EXHAUSTED")


def _resolve_date_range(
    run_mode: str,
    start_date: str | None,
    end_date: str | None,
) -> tuple[date | None, date, date]:
    """Validate run mode and resolve watermark and crawl date boundaries."""
    if run_mode not in {"incremental", "backfill"}:
        raise ValueError(f"Unsupported run mode: {run_mode}")

    today = datetime.now(VN_TZ).date()

    if run_mode == "backfill":
        if not start_date or not end_date:
            raise ValueError("Backfill requires both start_date and end_date.")
        crawl_start_date = parse_iso_date(start_date, "start_date")
        crawl_end_date = parse_iso_date(end_date, "end_date")
        if crawl_start_date > crawl_end_date:
            raise ValueError("start_date must be less than or equal to end_date.")
        return None, crawl_start_date, crawl_end_date

    watermark = get_watermark(DATASET_NAME)
    crawl_start_date = (watermark + timedelta(days=1)) if watermark else START_DATE_DEFAULT
    crawl_end_date = parse_iso_date(end_date, "end_date") if end_date else (today - timedelta(days=1))
    return watermark, crawl_start_date, crawl_end_date


def _fetch_date(
    sessions: Queue[requests.Session],
    data_date: date,
) -> tuple[date, requests.Response | None, list[str] | None, str | None, str | None]:
    """Fetch and validate a single date using a pooled session."""
    session = sessions.get()
    try:
        response = _fetch_nsmo_power(session, data_date)
        sources, error_reason = _validate_nsmo_power_payload(response.text)
        return data_date, response, sources, error_reason, None
    except (requests.RequestException, RuntimeError) as exc:
        return data_date, None, None, None, str(exc)
    finally:
        sessions.put(session)


def _run_nsmo_power_ingestion(
    metrics: dict[str, Any],
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
    *,
    resolved_range: tuple[date | None, date, date] | None = None,
    ingestion_timestamp: datetime | None = None,
) -> tuple[str, date, date]:
    """Fetch NSMO power reports in parallel and write rolling Bronze batches."""
    watermark, crawl_start_date, crawl_end_date = (
        resolved_range if resolved_range is not None else _resolve_date_range(run_mode, start_date, end_date)
    )
    if crawl_start_date > crawl_end_date:
        logger.info("No new dates to crawl for %s. Dataset is up to date.", DATASET_NAME)
        return "NO_DATA", crawl_start_date, crawl_end_date

    run_timestamp = ingestion_timestamp or datetime.now(timezone.utc)
    ingest_date = run_timestamp.astimezone(VN_TZ).date().isoformat()
    batch_id = metrics["run_id"]
    total_days = (crawl_end_date - crawl_start_date).days + 1
    worker_count = min(FETCH_WORKERS, total_days)
    failed_dates: list[str] = []
    spark = None

    try:
        with ExitStack() as stack:
            sessions: Queue[requests.Session] = Queue()
            for _ in range(worker_count):
                sessions.put(stack.enter_context(_create_nsmo_power_session()))

            with ThreadPoolExecutor(max_workers=worker_count) as executor:
                for offset in range(0, total_days, WRITE_BATCH_DAYS):
                    batch_dates = (
                        crawl_start_date + timedelta(days=idx)
                        for idx in range(offset, min(offset + WRITE_BATCH_DAYS, total_days))
                    )
                    records: list[dict] = []
                    last_successful_date: date | None = None

                    for current_date, response, sources, error_reason, error in executor.map(
                        partial(_fetch_date, sessions), batch_dates
                    ):
                        if error is not None:
                            failed_dates.append(f"{current_date}:{error}")
                            continue

                        if error_reason:
                            failed_dates.append(f"{current_date}:{error_reason}:{_format_response_details(response)}")
                            continue

                        records.append(
                            build_bronze_record(
                                batch_id=batch_id,
                                index=metrics["records_written"] + len(records) + 1,
                                source_name=SOURCE_NAME,
                                source_url=response.url,
                                source_data_date=current_date.isoformat(),
                                ingestion_timestamp=run_timestamp,
                                ingest_date=ingest_date,
                                raw=response.text,
                            )
                        )
                        last_successful_date = current_date

                        new_sources = sorted(set(sources) - EXPECTED_SOURCES)
                        if new_sources:
                            logger.warning("NEW_SOURCE: Report %s has new sources: %s", current_date, new_sources)

                    if records:
                        should_update_wm = run_mode == "incremental"
                        watermark_date = (
                            (max(watermark, last_successful_date) if watermark else last_successful_date)
                            if should_update_wm
                            else None
                        )
                        if spark is None:
                            spark = create_spark_session("ingest_nsmo_power")
                        write_raw_bronze(
                            spark,
                            records,
                            TABLE_NAME,
                            ingest_date,
                            watermark_date,
                            namespace=NAMESPACE,
                            dataset_name=DATASET_NAME,
                            update_watermark_after_write=should_update_wm,
                        )
                        if should_update_wm:
                            watermark = watermark_date
                        metrics["records_written"] += len(records)
                        logger.info(
                            "Wrote %d NSMO power reports through %s (%d total).",
                            len(records), last_successful_date, metrics["records_written"],
                        )
    finally:
        metrics["records_rejected"] = len(failed_dates)
        metrics["records_read"] = metrics["records_written"] + metrics["records_rejected"]
        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped.")

    if failed_dates:
        raise RuntimeError("NSMO power ingestion incomplete: " + "; ".join(failed_dates))

    logger.info(
        "Fetched %d NSMO power reports%s.",
        metrics["records_written"],
        "; Bronze watermark updated after write" if run_mode == "incremental" else " (backfill; watermark unchanged)",
    )
    return "SUCCESS", crawl_start_date, crawl_end_date


def main(
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
) -> None:
    """Execute the main Bronze ingestion workflow for NSMO power data."""
    configure_utf8_stdout()
    ingestion_timestamp = datetime.now(timezone.utc)
    ingest_date = ingestion_timestamp.astimezone(VN_TZ).date().isoformat()
    batch_id = ingestion_timestamp.strftime("%Y%m%d%H%M%S")

    watermark, crawl_start_date, crawl_end_date = _resolve_date_range(run_mode, start_date, end_date)
    logger.info("Starting ingest_nsmo_power ingestion: batch_id=%s, ingest_date=%s", batch_id, ingest_date)

    start_ingestion_log(
        run_id=batch_id,
        dataset_name=DATASET_NAME,
        run_mode=run_mode,
        start_date=crawl_start_date,
        end_date=crawl_end_date,
        started_at=ingestion_timestamp,
    )

    start_time = time.time()
    metrics: dict[str, Any] = {
        "run_id": batch_id,
        "records_read": 0,
        "records_written": 0,
        "records_rejected": 0,
    }
    status = "SUCCESS"
    error_msg: str | None = None

    try:
        status, _, _ = _run_nsmo_power_ingestion(
            metrics,
            run_mode=run_mode,
            start_date=start_date,
            end_date=end_date,
            resolved_range=(watermark, crawl_start_date, crawl_end_date),
            ingestion_timestamp=ingestion_timestamp,
        )
    except Exception as exc:
        status = "FAILED"
        error_msg = str(exc)
        raise
    finally:
        finish_ingestion_log(
            run_id=batch_id,
            status=status,
            records_count=metrics["records_written"],
            error_message=error_msg,
            finished_at=datetime.now(timezone.utc),
            duration_seconds=time.time() - start_time,
            records_read=metrics["records_read"],
            records_written=metrics["records_written"],
            records_rejected=metrics["records_rejected"],
            dataset_name=DATASET_NAME,
            start_date=crawl_start_date,
            end_date=crawl_end_date,
        )


if __name__ == "__main__":
    main()
