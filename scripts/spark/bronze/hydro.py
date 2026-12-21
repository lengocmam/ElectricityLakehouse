"""Bronze ingestion for EVN hydropower reservoir snapshots."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import time

import requests

from bronze.bronze_utils import (
    BRONZE_NAMESPACE,
    CrawlResult,
    RunContext,
    build_bronze_record,
    run_bronze_ingestion,
)
from bronze.http_client import (
    DEFAULT_BROWSER_HEADERS,
    create_legacy_tls_session,
    validate_payload_common,
)
from utils.logging import create_logger

logger = create_logger(__name__)

BASE_URL = "https://hochuathuydien.evn.com.vn/PageHoChuaThuyDienEmbedEVN.aspx"
SOURCE_NAME = "evn_hydro"
NAMESPACE = BRONZE_NAMESPACE
TABLE_NAME = f"{BRONZE_NAMESPACE}.evn_hydro"
HEADERS = DEFAULT_BROWSER_HEADERS

END_OF_DAY_HOUR = 23
END_OF_DAY_MINUTE = 0


def _build_end_of_day_td_param(data_date: date) -> str:
    """Build the end-of-day time parameter string for a given date."""
    return (
        f"{data_date.day:02d}/{data_date.month:02d}/{data_date.year} "
        f"{END_OF_DAY_HOUR:02d}:{END_OF_DAY_MINUTE:02d}"
    )


def _validate_hydro_payload(text: str) -> tuple[bool, str | None]:
    """Validate EVN Hydro HTML payload for empty response, maintenance, captcha, or missing table."""
    is_valid, reason = validate_payload_common(text)
    if not is_valid:
        return False, reason

    lower_text = text.lower()
    if "server error in" in lower_text or "runtime error" in lower_text:
        return False, "SERVER_ERROR_PAGE"
    if "<table" not in lower_text and "<tr" not in lower_text:
        return False, "NO_DATA_TABLE"
    return True, None


def _crawl_hydro_dates(
    session: requests.Session,
    start_date: date,
    end_date: date,
    ingestion_timestamp: datetime,
    ingest_date: str,
    batch_id: str,
) -> tuple[list[dict], list[tuple[date, str]]]:
    """Crawl raw HTML snapshots for reservoir data within the specified date range."""
    records: list[dict] = []
    failed_dates: list[tuple[date, str]] = []
    current_date = start_date
    index = 1

    while current_date <= end_date:
        source_data_date = current_date.isoformat()
        try:
            response = session.get(
                BASE_URL,
                params={"td": _build_end_of_day_td_param(current_date)},
                headers=HEADERS,
                timeout=60,
            )
            response.raise_for_status()

            is_valid, error_reason = _validate_hydro_payload(response.text)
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
        except Exception as exc:
            logger.error("Error crawling data_date=%s: %s", source_data_date, exc)
            failed_dates.append((current_date, f"REQUEST_ERROR: {exc}"))

        current_date += timedelta(days=1)
        time.sleep(0.1)

    return records, failed_dates


def main(
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
) -> None:
    """Run the bronze ingestion pipeline for hydro data."""

    def _crawl(ctx: RunContext) -> CrawlResult:
        with create_legacy_tls_session(BASE_URL) as session:
            records, failed_dates = _crawl_hydro_dates(
                session=session,
                start_date=ctx.start_date,
                end_date=ctx.end_date,
                ingestion_timestamp=ctx.ingestion_timestamp,
                ingest_date=ctx.ingest_date,
                batch_id=ctx.batch_id,
            )
        return CrawlResult(records=records, failed_items=failed_dates)

    run_bronze_ingestion(
        app_name="ingest_evn_hydro",
        dataset_name=SOURCE_NAME,
        table_name=TABLE_NAME,
        crawl_fn=_crawl,
        run_mode=run_mode,
        start_date=start_date,
        end_date=end_date,
    )


if __name__ == "__main__":
    main()
