"""Shared Bronze schema, record builder, run-context resolution, lifecycle runner, and Iceberg writer."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
import sys
import time
from typing import Any, Callable
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

from bronze.control import get_watermark, update_watermark
from utils.audit import finish_ingestion_log, start_ingestion_log
from utils.logging import create_logger
from utils.spark import create_spark_session

logger = create_logger(__name__)

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
BRONZE_NAMESPACE = "nessie.bronze"
START_DATE_DEFAULT = date(2023, 5, 28)

BRONZE_RAW_SCHEMA = StructType([
    StructField("bronze_key", StringType(), False),
    StructField("source_name", StringType(), False),
    StructField("source_url", StringType(), False),
    StructField("source_data_date", StringType(), True),
    StructField("source_data_start_date", StringType(), True),
    StructField("source_data_end_date", StringType(), True),
    StructField("batch_id", StringType(), False),
    StructField("ingestion_timestamp", StringType(), False),
    StructField("ingest_date", StringType(), False),
    StructField("raw", StringType(), False),
])


@dataclass(frozen=True)
class RunContext:
    """Normalized execution metadata and date boundaries for a Bronze run."""

    batch_id: str
    ingestion_timestamp: datetime
    ingest_date: str
    run_mode: str
    start_date: date | None
    end_date: date | None
    watermark: date | None


@dataclass
class CrawlResult:
    """Standard output returned by source-specific Bronze crawl functions."""

    records: list[dict]
    failed_items: list[tuple[Any, str]] = field(default_factory=list)
    last_successful_date: date | None = None
    treat_empty_as_failure: bool = True


def configure_utf8_stdout() -> None:
    """Ensure stdout uses UTF-8 encoding without raising on unencodable characters."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def parse_iso_date(value: str, arg_name: str = "date") -> date:
    """Parse a YYYY-MM-DD date string with a clear error message."""
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"{arg_name} must use YYYY-MM-DD format. Received: {value}") from exc


def build_bronze_record(
    *,
    batch_id: str,
    index: int,
    source_name: str,
    source_url: str,
    ingestion_timestamp: datetime,
    ingest_date: str,
    raw: str,
    source_data_date: str | None = None,
    source_data_start_date: str | None = None,
    source_data_end_date: str | None = None,
    key_padding: int = 0,
) -> dict[str, Any]:
    """Build a standardized 10-column record matching BRONZE_RAW_SCHEMA."""
    suffix = f"{index:0{key_padding}d}" if key_padding > 0 else str(index)
    return {
        "bronze_key": f"{batch_id}_{suffix}",
        "source_name": source_name,
        "source_url": source_url,
        "source_data_date": source_data_date,
        "source_data_start_date": source_data_start_date,
        "source_data_end_date": source_data_end_date,
        "batch_id": batch_id,
        "ingestion_timestamp": ingestion_timestamp.isoformat(),
        "ingest_date": ingest_date,
        "raw": raw,
    }


def resolve_run_context(
    *,
    dataset_name: str,
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
    default_start_date: date = START_DATE_DEFAULT,
    compute_incremental_range: bool = True,
) -> RunContext:
    """Validate run mode and resolve crawl date range, watermark, and batch metadata."""
    if run_mode not in {"incremental", "backfill"}:
        raise ValueError(f"Unsupported run mode: {run_mode}")

    ingestion_timestamp = datetime.now(timezone.utc)
    ingest_date = ingestion_timestamp.astimezone(VN_TZ).date().isoformat()
    batch_id = ingestion_timestamp.strftime("%Y%m%d%H%M%S")

    if run_mode == "backfill":
        if start_date is None or end_date is None:
            raise ValueError("Backfill requires both start_date and end_date.")
        crawl_start_date = parse_iso_date(start_date, "start_date")
        crawl_end_date = parse_iso_date(end_date, "end_date")
        if crawl_start_date > crawl_end_date:
            raise ValueError("start_date must be less than or equal to end_date.")
        watermark = None
        logger.info("Run mode: backfill. Date range: %s to %s", crawl_start_date, crawl_end_date)
    else:
        watermark = get_watermark(dataset_name)
        if compute_incremental_range:
            crawl_start_date = (watermark + timedelta(days=1)) if watermark else default_start_date
            crawl_end_date = datetime.now(VN_TZ).date() - timedelta(days=1)
            logger.info(
                "Run mode: incremental. Previous watermark: %s. Date range: %s to %s",
                watermark, crawl_start_date, crawl_end_date,
            )
        else:
            crawl_start_date = None
            crawl_end_date = None
            logger.info("Run mode: incremental. Previous watermark: %s", watermark)

    return RunContext(
        batch_id=batch_id,
        ingestion_timestamp=ingestion_timestamp,
        ingest_date=ingest_date,
        run_mode=run_mode,
        start_date=crawl_start_date,
        end_date=crawl_end_date,
        watermark=watermark,
    )


def write_raw_bronze(
    spark: SparkSession,
    records: list[dict],
    table_name: str,
    ingest_date: str,
    last_successful_data_date: date | None,
    *,
    namespace: str | None = None,
    fail_on_empty: bool = False,
    dataset_name: str,
    update_watermark_after_write: bool = True,
) -> bool:
    """Write raw records to the Bronze Iceberg table and update watermark."""
    if not records:
        if fail_on_empty:
            logger.error("No records were successfully crawled.")
            raise RuntimeError("No records were successfully crawled.")
        logger.info("No records to write to Bronze.")
        return False

    df = spark.createDataFrame(records, schema=BRONZE_RAW_SCHEMA)

    if namespace:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    if spark.catalog.tableExists(table_name):
        logger.info("Appending %d records to %s.", len(records), table_name)
        df.writeTo(table_name).append()
    else:
        logger.info("Creating %s and writing %d records.", table_name, len(records))
        df.writeTo(table_name).using("iceberg").partitionedBy("ingest_date").create()

    if update_watermark_after_write:
        if last_successful_data_date is None:
            raise ValueError(
                "last_successful_data_date is required when update_watermark_after_write=True."
            )
        update_watermark(dataset_name=dataset_name, data_date=last_successful_data_date)
        logger.info("Watermark updated to %s for %s.", last_successful_data_date, dataset_name)

    logger.info("Bronze ingestion completed successfully.")
    return True


def _format_failed_item(item: Any) -> str:
    return item.isoformat() if isinstance(item, date) else str(item)


def run_bronze_ingestion(
    *,
    app_name: str,
    dataset_name: str,
    table_name: str,
    crawl_fn: Callable[[RunContext], CrawlResult],
    run_mode: str = "incremental",
    start_date: str | None = None,
    end_date: str | None = None,
    audit_dataset_name: str | None = None,
    namespace: str = BRONZE_NAMESPACE,
    compute_incremental_range: bool = True,
    default_start_date: date = START_DATE_DEFAULT,
    fail_on_empty: bool = False,
    raise_on_empty: bool = False,
    raise_on_partial: bool = False,
    pre_write_hook: Callable[[SparkSession], None] | None = None,
) -> None:
    """Execute the standard Bronze lifecycle: context -> audit -> crawl -> Iceberg write -> watermark."""
    configure_utf8_stdout()
    audit_name = audit_dataset_name or dataset_name
    ctx = resolve_run_context(
        dataset_name=dataset_name,
        run_mode=run_mode,
        start_date=start_date,
        end_date=end_date,
        default_start_date=default_start_date,
        compute_incremental_range=compute_incremental_range,
    )
    logger.info("Starting %s ingestion: batch_id=%s, ingest_date=%s", app_name, ctx.batch_id, ctx.ingest_date)

    start_ingestion_log(
        run_id=ctx.batch_id,
        dataset_name=audit_name,
        run_mode=ctx.run_mode,
        start_date=ctx.start_date,
        end_date=ctx.end_date,
        started_at=ctx.ingestion_timestamp,
    )

    start_time = time.time()
    status = "SUCCESS"
    error_msg: str | None = None
    records_count = 0
    failed_items: list[tuple[Any, str]] = []
    successful_dates: list[date] = []
    wrote_to_bronze = False
    spark: SparkSession | None = None

    try:
        if ctx.start_date is not None and ctx.end_date is not None and ctx.start_date > ctx.end_date:
            logger.info("No new dates to crawl for %s. Dataset is up to date.", dataset_name)
            return

        result = crawl_fn(ctx)
        records = result.records
        failed_items = result.failed_items
        records_count = len(records)

        if failed_items:
            error_msg = "; ".join(f"{_format_failed_item(item)} - {reason}" for item, reason in failed_items)
            for item, reason in failed_items:
                logger.error("Failed item %s: %s", _format_failed_item(item), reason)

        if records_count > 0:
            status = "PARTIAL" if failed_items else "SUCCESS"
        else:
            if result.treat_empty_as_failure:
                status = "FAILED"
                logger.warning("No %s records were crawled. Nothing to write to Bronze.", dataset_name)
                error_msg = error_msg or f"No {dataset_name} records were crawled."
                if raise_on_empty:
                    raise RuntimeError(error_msg)
            else:
                logger.info("No %s items found for requested range. Dataset is up to date.", dataset_name)
            return

        successful_dates = [
            date.fromisoformat(rec["source_data_date"])
            for rec in records
            if rec.get("source_data_date")
        ]
        last_successful_date = result.last_successful_date or (max(successful_dates) if successful_dates else None)
        if last_successful_date is None:
            status = "FAILED"
            raise RuntimeError("Records were crawled, but no valid source date was found.")

        logger.info(
            "Run status: %s. Records to write: %d. Furthest successful date: %s",
            status, records_count, last_successful_date.isoformat(),
        )

        spark = create_spark_session(app_name)
        if pre_write_hook is not None:
            pre_write_hook(spark)

        should_update_wm = ctx.run_mode == "incremental"
        write_raw_bronze(
            spark,
            records,
            table_name,
            ctx.ingest_date,
            last_successful_date if should_update_wm else None,
            namespace=namespace,
            fail_on_empty=fail_on_empty,
            dataset_name=dataset_name,
            update_watermark_after_write=should_update_wm,
        )
        wrote_to_bronze = True

        if failed_items and raise_on_partial:
            raise RuntimeError(f"{dataset_name} partial ingestion: {error_msg}")

    except Exception as exc:
        status = "FAILED"
        error_msg = str(exc)
        raise

    finally:
        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped.")

        failed_count = len(failed_items)
        min_date = min(successful_dates) if successful_dates else ctx.start_date
        max_date = max(successful_dates) if successful_dates else ctx.end_date
        finish_ingestion_log(
            run_id=ctx.batch_id,
            status=status,
            records_count=records_count,
            error_message=error_msg,
            finished_at=datetime.now(timezone.utc),
            duration_seconds=time.time() - start_time,
            records_read=records_count + failed_count,
            records_written=records_count if wrote_to_bronze else 0,
            records_rejected=failed_count,
            dataset_name=audit_name,
            start_date=min_date,
            end_date=max_date,
        )
