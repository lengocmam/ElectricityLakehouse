"""Bronze ingestion for NSMO regional & national power load curves."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import json
import time

import requests
import urllib3

from bronze.bronze_utils import (
    BRONZE_NAMESPACE,
    CrawlResult,
    RunContext,
    build_bronze_record,
    run_bronze_ingestion,
)
from bronze.http_client import DEFAULT_BROWSER_HEADERS, validate_payload_common
from utils.logging import create_logger

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logger = create_logger(__name__)

BASE_URL = "https://www.nsmo.vn"
API_PATH = "/api/services/app/Pages/GetChartPhuTaiVM"
SOURCE_NAME = "nsmo"
DATASET_NAME = "nsmo_load"
NAMESPACE = BRONZE_NAMESPACE
TABLE_NAME = f"{BRONZE_NAMESPACE}.nsmo_load"

HEADERS = {
    "User-Agent": DEFAULT_BROWSER_HEADERS["User-Agent"],
    "Accept": "application/json, text/plain, */*",
    "Referer": f"{BASE_URL}/HeThongDien",
    "X-Requested-With": "XMLHttpRequest",
}


def _create_nsmo_session() -> requests.Session:
    """Create and warm up a session for NSMO load API requests."""
    session = requests.Session()
    session.headers.update(HEADERS)
    session.get(f"{BASE_URL}/HeThongDien", verify=False, timeout=30)
    return session


def _validate_nsmo_payload(text: str) -> tuple[bool, str | None]:
    """Validate NSMO JSON payload for empty response, maintenance, captcha, or empty data."""
    is_valid, reason = validate_payload_common(text, expect_json=True)
    if not is_valid:
        return False, reason

    try:
        payload = json.loads(text)
    except Exception as exc:
        return False, f"INVALID_JSON: {exc}"

    if not isinstance(payload, dict):
        return False, "INVALID_JSON_STRUCTURE"
    if payload.get("success") is False:
        err = payload.get("error", {})
        err_msg = err.get("message") if isinstance(err, dict) else str(err)
        return False, f"API_ERROR: {err_msg or 'Unsuccessful response'}"

    result = payload.get("result")
    if result is None:
        raw_data = payload.get("data")
        return False, ("EMPTY_DATA" if raw_data in (None, []) else "MISSING_RESULT")

    if isinstance(result, dict):
        if result.get("status") is False:
            return False, f"API_STATUS_FALSE: {result.get('message') or 'status is false'}"
        inner_data = result.get("data")
        if inner_data in (None, []):
            return False, "EMPTY_DATA"
        if isinstance(inner_data, dict) and not inner_data.get("phuTais"):
            return False, "EMPTY_PHUTAIS"
    elif isinstance(result, list) and not result:
        return False, "EMPTY_RESULT"

    return True, None


def _crawl_nsmo_dates(
    session: requests.Session,
    start_date: date,
    end_date: date,
    ingestion_timestamp: datetime,
    ingest_date: str,
    batch_id: str,
) -> tuple[list[dict], list[tuple[date, str]]]:
    """Fetch raw NSMO load payloads across the specified date range."""
    records: list[dict] = []
    failed_dates: list[tuple[date, str]] = []
    current_date = start_date
    index = 1

    while current_date <= end_date:
        day_str_api = current_date.strftime("%d/%m/%Y")
        source_data_date = current_date.isoformat()

        try:
            response = session.get(f"{BASE_URL}{API_PATH}", params={"day": day_str_api}, verify=False, timeout=30)
            response.raise_for_status()

            content_type = response.headers.get("content-type", "")
            if "application/json" not in content_type.lower():
                logger.info("Response is not JSON, re-warming session and retrying.")
                session.get(f"{BASE_URL}/HeThongDien", verify=False, timeout=30)
                response = session.get(f"{BASE_URL}{API_PATH}", params={"day": day_str_api}, verify=False, timeout=30)
                response.raise_for_status()
                content_type = response.headers.get("content-type", "")
                if "application/json" not in content_type.lower():
                    raise RuntimeError(f"Expected JSON but received {content_type}. URL: {response.url}")

            is_valid, error_reason = _validate_nsmo_payload(response.text)
            if not is_valid:
                logger.warning("Invalid payload for data_date=%s: %s", source_data_date, error_reason)
                failed_dates.append((current_date, error_reason))
            else:
                records.append(
                    build_bronze_record(
                        batch_id=batch_id,
                        index=index,
                        source_name=SOURCE_NAME,
                        source_url=response.url,
                        source_data_date=source_data_date,
                        ingestion_timestamp=ingestion_timestamp,
                        ingest_date=ingest_date,
                        raw=response.text,
                    )
                )
                index += 1
        except (requests.RequestException, RuntimeError) as exc:
            logger.error("Failed to fetch data for data_date=%s: %s", source_data_date, exc)
            failed_dates.append((current_date, f"REQUEST_ERROR: {exc}"))

        current_date += timedelta(days=1)
        time.sleep(0.1)

    return records, failed_dates


def main(
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
) -> None:
    """Execute the main ingestion workflow for NSMO load data."""

    def _crawl(ctx: RunContext) -> CrawlResult:
        with _create_nsmo_session() as session:
            records, failed_dates = _crawl_nsmo_dates(
                session=session,
                start_date=ctx.start_date,
                end_date=ctx.end_date,
                ingestion_timestamp=ctx.ingestion_timestamp,
                ingest_date=ctx.ingest_date,
                batch_id=ctx.batch_id,
            )
        return CrawlResult(records=records, failed_items=failed_dates)

    run_bronze_ingestion(
        app_name="ingest_nsmo_load",
        dataset_name=DATASET_NAME,
        table_name=TABLE_NAME,
        crawl_fn=_crawl,
        run_mode=run_mode,
        start_date=start_date,
        end_date=end_date,
        raise_on_empty=True,
        raise_on_partial=True,
    )


if __name__ == "__main__":
    main()
