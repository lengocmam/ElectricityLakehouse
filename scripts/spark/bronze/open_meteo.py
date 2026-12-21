"""Bronze ingestion for Open-Meteo archive hourly and daily weather data."""

from __future__ import annotations

from datetime import date, datetime, timedelta
import json
import random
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
    parse_retry_after,
    validate_payload_common,
)
from utils.locations import LOCATIONS
from utils.logging import create_logger

logger = create_logger(__name__)

BASE_URL = "https://archive-api.open-meteo.com/v1/archive"
SOURCE_NAME = "open-meteo"
AUDIT_DATASET_NAME = "open_meteo"
NAMESPACE = BRONZE_NAMESPACE
TABLE_NAME = f"{BRONZE_NAMESPACE}.open_meteo"
OPEN_METEO_DATE_COLUMNS = ("source_data_start_date", "source_data_end_date")

REQUEST_WINDOW_DAYS = 14
MAX_RETRIES = 5
INITIAL_BACKOFF_SECONDS = 2
DEFAULT_429_WAIT_SECONDS = 60

LATITUDES = ",".join(str(location["latitude"]) for location in LOCATIONS)
LONGITUDES = ",".join(str(location["longitude"]) for location in LOCATIONS)

HOURLY_VARIABLES = [
    "temperature_2m",
    "apparent_temperature",
    "relative_humidity_2m",
    "precipitation",
    "cloud_cover",
    "shortwave_radiation",
    "wind_speed_10m",
    "weather_code",
]

DAILY_VARIABLES = [
    "weather_code",
    "temperature_2m_mean",
    "temperature_2m_max",
    "temperature_2m_min",
    "precipitation_sum",
    "precipitation_hours",
    "sunshine_duration",
    "cloud_cover_mean",
    "shortwave_radiation_sum",
    "wind_speed_10m_max",
]

HEADERS = {
    "User-Agent": DEFAULT_BROWSER_HEADERS["User-Agent"],
    "Accept": "application/json",
}


def _validate_open_meteo_payload(text: str) -> tuple[bool, str | None]:
    """Validate Open-Meteo JSON payload for empty response, maintenance, captcha, or API error."""
    is_valid, reason = validate_payload_common(text, expect_json=True)
    if not is_valid:
        return False, reason

    try:
        data = json.loads(text)
    except Exception as exc:
        return False, f"INVALID_JSON: {exc}"

    if isinstance(data, dict) and data.get("error"):
        return False, f"API_ERROR: {data.get('reason', 'Unknown error')}"
    if not data:
        return False, "EMPTY_DATA"
    return True, None


def _fetch_open_meteo(
    window_start_date: date,
    window_end_date: date,
    ingestion_timestamp: datetime,
    ingest_date: str,
    batch_id: str,
    task_index: int,
    session: requests.Session,
) -> tuple[dict | None, tuple[date, str] | None]:
    """Fetch a single 14-day window of Open-Meteo archive data with rate-limit handling."""
    window_start_str = window_start_date.isoformat()
    window_end_str = window_end_date.isoformat()
    params = {
        "latitude": LATITUDES,
        "longitude": LONGITUDES,
        "start_date": window_start_str,
        "end_date": window_end_str,
        "hourly": ",".join(HOURLY_VARIABLES),
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": "Asia/Ho_Chi_Minh",
    }

    minutely_attempt = 0
    general_attempt = 0

    while True:
        try:
            response = session.get(BASE_URL, params=params, timeout=120)

            if response.status_code == 429:
                error_message = response.text
                error_lower = error_message.lower()

                if "daily api request limit exceeded" in error_lower:
                    logger.warning("Daily limit exceeded for window %s to %s", window_start_str, window_end_str)
                    return None, (window_start_date, error_message)

                if "hourly api request limit exceeded" in error_lower:
                    logger.warning("Hourly limit exceeded for window %s to %s, sleeping 1 hour", window_start_str, window_end_str)
                    time.sleep(3600)
                    continue

                minutely_attempt += 1
                if minutely_attempt >= MAX_RETRIES:
                    return None, (window_start_date, error_message)

                retry_after = parse_retry_after(response.headers.get("Retry-After"))
                wait_seconds = (
                    retry_after
                    if retry_after is not None
                    else DEFAULT_429_WAIT_SECONDS * (2 ** (minutely_attempt - 1))
                ) + random.uniform(0, 1)
                logger.warning(
                    "Minutely rate limit hit for window %s to %s (retry %d/%d), sleeping %.1fs",
                    window_start_str, window_end_str, minutely_attempt, MAX_RETRIES, wait_seconds,
                )
                time.sleep(wait_seconds)
                continue

            response.raise_for_status()

            is_valid, error_reason = _validate_open_meteo_payload(response.text)
            if not is_valid:
                logger.warning("Invalid payload for window %s to %s: %s", window_start_str, window_end_str, error_reason)
                return None, (window_start_date, error_reason)

            record = build_bronze_record(
                batch_id=batch_id,
                index=task_index,
                key_padding=6,
                source_name=SOURCE_NAME,
                source_url=response.url,
                source_data_start_date=window_start_str,
                source_data_end_date=window_end_str,
                ingestion_timestamp=ingestion_timestamp,
                ingest_date=ingest_date,
                raw=response.text,
            )
            return record, None

        except (requests.RequestException, RuntimeError) as exc:
            general_attempt += 1
            if general_attempt >= MAX_RETRIES:
                return None, (window_start_date, str(exc))

            wait_seconds = INITIAL_BACKOFF_SECONDS * (2 ** (general_attempt - 1))
            logger.error(
                "Request failed for window %s to %s (retry %d/%d), sleeping %ds: %s",
                window_start_str, window_end_str, general_attempt, MAX_RETRIES, wait_seconds, exc,
            )
            time.sleep(wait_seconds)


def _crawl_open_meteo_dates(
    start_date: date,
    end_date: date,
    ingestion_timestamp: datetime,
    ingest_date: str,
    batch_id: str,
) -> tuple[list[dict], list[tuple[date, str]], date | None]:
    """Crawl Open-Meteo archive data in 14-day windows across the requested date range."""
    records: list[dict] = []
    failed_dates: list[tuple[date, str]] = []
    total_dates = (end_date - start_date).days + 1
    total_requests = (total_dates + REQUEST_WINDOW_DAYS - 1) // REQUEST_WINDOW_DAYS
    logger.info(
        "Starting crawl for %d dates using %d requests and %d locations.",
        total_dates, total_requests, len(LOCATIONS),
    )

    completed_requests = 0
    last_successful_window_end_date: date | None = None

    with requests.Session() as session:
        session.headers.update(HEADERS)
        window_start_date = start_date
        while window_start_date <= end_date:
            window_end_date = min(window_start_date + timedelta(days=REQUEST_WINDOW_DAYS - 1), end_date)
            record, error = _fetch_open_meteo(
                window_start_date=window_start_date,
                window_end_date=window_end_date,
                ingestion_timestamp=ingestion_timestamp,
                ingest_date=ingest_date,
                batch_id=batch_id,
                task_index=completed_requests + 1,
                session=session,
            )

            if record is not None:
                records.append(record)
                last_successful_window_end_date = window_end_date
                completed_requests += 1
            elif error is not None:
                failed_dates.append(error)
                logger.error("Failed window %s to %s: %s", window_start_date.isoformat(), window_end_date.isoformat(), error[1])
                if "daily api request limit exceeded" in str(error[1]).lower():
                    logger.warning("Breaking crawl due to daily rate limit.")
                    break

            window_start_date = window_end_date + timedelta(days=1)

    records.sort(key=lambda rec: rec["bronze_key"])
    return records, failed_dates, last_successful_window_end_date


def _ensure_open_meteo_date_columns(spark) -> None:
    """Ensure that window start/end date columns exist on legacy open_meteo Bronze tables."""
    if not spark.catalog.tableExists(TABLE_NAME):
        return
    existing_columns = {field.name for field in spark.table(TABLE_NAME).schema.fields}
    missing_columns = [col for col in OPEN_METEO_DATE_COLUMNS if col not in existing_columns]
    if missing_columns:
        columns_sql = ", ".join(f"{col} STRING" for col in missing_columns)
        spark.sql(f"ALTER TABLE {TABLE_NAME} ADD COLUMNS ({columns_sql})")


def main(
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
) -> None:
    """Run the main extraction and load process for Open-Meteo data."""

    def _crawl(ctx: RunContext) -> CrawlResult:
        records, failed_dates, last_window_end = _crawl_open_meteo_dates(
            start_date=ctx.start_date,
            end_date=ctx.end_date,
            ingestion_timestamp=ctx.ingestion_timestamp,
            ingest_date=ctx.ingest_date,
            batch_id=ctx.batch_id,
        )
        return CrawlResult(
            records=records,
            failed_items=failed_dates,
            last_successful_date=last_window_end,
        )

    run_bronze_ingestion(
        app_name="ingest_open_meteo",
        dataset_name=SOURCE_NAME,
        audit_dataset_name=AUDIT_DATASET_NAME,
        table_name=TABLE_NAME,
        crawl_fn=_crawl,
        run_mode=run_mode,
        start_date=start_date,
        end_date=end_date,
        pre_write_hook=_ensure_open_meteo_date_columns,
    )


if __name__ == "__main__":
    main()
