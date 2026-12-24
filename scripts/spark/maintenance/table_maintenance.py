"""Apache Iceberg Table Maintenance & Governance Procedure."""
import argparse
from datetime import datetime, timedelta, timezone
from pyspark.sql import SparkSession

from utils.spark import create_spark_session
from utils.logging import create_logger

logger = create_logger(__name__)

SILVER_TABLES = [
    "nessie.silver.power_daily",
    "nessie.silver.generation",
    "nessie.silver.hydro",
    "nessie.silver.load",
    "nessie.silver.power_hourly",
    "nessie.silver.weather_daily",
    "nessie.silver.weather_hourly",
    "nessie.silver.power_daily_reject",
    "nessie.silver.generation_reject",
    "nessie.silver.hydro_reject",
    "nessie.silver.load_reject",
    "nessie.silver.power_hourly_reject",
    "nessie.silver.weather_daily_reject",
    "nessie.silver.weather_hourly_reject",
]

GOLD_TABLES = [
    "nessie.gold.fact_load_hourly",
    "nessie.gold.fact_generation_power_hourly",
    "nessie.gold.fact_weather_hourly",
    "nessie.gold.fact_weather_daily",
    "nessie.gold.fact_hydro_status",
    "nessie.gold.fact_generation_daily",
    "nessie.gold.fact_generation_power_daily",
    "nessie.gold.fact_ml_day_ahead_dispatch",
    "nessie.gold.dim_date",
    "nessie.gold.dim_time",
    "nessie.gold.dim_region",
    "nessie.gold.dim_location",
    "nessie.gold.dim_plant",
    "nessie.gold.dim_energy_source",
    "nessie.gold.dim_period",
]


def _ensure_gc_enabled(spark: SparkSession, table_name: str) -> None:
    """Enable Iceberg table GC (single-branch Nessie catalog usage)."""
    try:
        rows = spark.sql(f"SHOW TBLPROPERTIES {table_name} ('gc.enabled')").collect()
        current_val = str(rows[0][1]).strip().lower() if rows and len(rows[0]) > 1 else ""
        if current_val != "true":
            logger.info("Enabling gc.enabled=true for %s (was %r)", table_name, current_val)
            spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ('gc.enabled' = 'true')")
    except Exception as exc:
        logger.warning("Could not enable gc.enabled for %s: %s", table_name, exc)


def _expire_snapshots(spark: SparkSession, table_name: str, retention_days: int = 7, retain_last: int = 10) -> None:
    """Expire Iceberg snapshots older than retention_days while preserving retain_last snapshots."""
    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=retention_days)
    cutoff_ts = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S.000")

    logger.info("Expiring snapshots for %s before %s, retaining the latest %d", table_name, cutoff_ts, retain_last)
    try:
        sql = (
            f"CALL nessie.system.expire_snapshots("
            f"table => '{table_name}', "
            f"older_than => TIMESTAMP '{cutoff_ts}', "
            f"retain_last => {retain_last})"
        )
        rows = spark.sql(sql).collect()
        summary = rows[0].asDict() if rows else {}
        logger.info("Snapshot expiration completed for %s: %s", table_name, summary)
    except Exception as exc:
        logger.warning("Could not expire snapshots for %s: %s", table_name, exc)


def _remove_orphan_files(spark: SparkSession, table_name: str, retention_days: int = 7) -> None:
    """Remove orphaned data and metadata files no longer referenced by any snapshot."""
    cutoff_dt = datetime.now(timezone.utc) - timedelta(days=retention_days)
    cutoff_ts = cutoff_dt.strftime("%Y-%m-%d %H:%M:%S.000")

    logger.info("Removing orphan files for %s older than %s", table_name, cutoff_ts)
    try:
        sql = (
            f"CALL nessie.system.remove_orphan_files("
            f"table => '{table_name}', "
            f"older_than => TIMESTAMP '{cutoff_ts}', "
            f"prefix_listing => true)"
        )
        deleted_count = spark.sql(sql).count()
        logger.info("Orphan file cleanup completed for %s: %d files deleted", table_name, deleted_count)
    except Exception as exc:
        logger.warning("Could not remove orphan files for %s: %s", table_name, exc)


def _rewrite_data_files(spark: SparkSession, table_name: str) -> None:
    """Compact small data files to optimize I/O and query performance."""
    logger.info("Compacting data files for %s", table_name)
    try:
        sql = f"CALL nessie.system.rewrite_data_files(table => '{table_name}')"
        rows = spark.sql(sql).collect()
        summary = rows[0].asDict() if rows else {}
        logger.info("Data file compaction completed for %s: %s", table_name, summary)
    except Exception as exc:
        logger.warning("Could not compact data files for %s: %s", table_name, exc)


def _maintain_table(
    spark: SparkSession,
    table_name: str,
    retention_days: int = 7,
    do_compaction: bool = True,
    do_expire: bool = True,
    do_orphans: bool = True,
) -> None:
    """Perform full maintenance procedure on a single Iceberg table."""
    if not spark.catalog.tableExists(table_name):
        logger.info("Skipping maintenance for %s: table does not exist", table_name)
        return

    logger.info("Starting maintenance for %s", table_name)

    if do_expire or do_orphans:
        _ensure_gc_enabled(spark, table_name)

    if do_compaction:
        _rewrite_data_files(spark, table_name)

    if do_expire:
        _expire_snapshots(spark, table_name, retention_days=retention_days)

    if do_orphans:
        _remove_orphan_files(spark, table_name, retention_days=retention_days)


def main():
    parser = argparse.ArgumentParser(description="Iceberg Table Governance & Maintenance")
    parser.add_argument("--layer", choices=["all", "silver", "gold"], default="all")
    parser.add_argument("--table", type=str, default=None, help="Explicit table name (e.g. nessie.silver.load)")
    parser.add_argument("--retention-days", type=int, default=7, help="Snapshot retention period in days (default: 7)")
    parser.add_argument("--skip-compaction", action="store_true", help="Skip rewrite_data_files")
    parser.add_argument("--skip-expire", action="store_true", help="Skip expire_snapshots")
    parser.add_argument("--skip-orphans", action="store_true", help="Skip remove_orphan_files")
    args = parser.parse_args()

    spark = create_spark_session("iceberg_table_maintenance")
    spark.sparkContext.setLogLevel("WARN")

    try:
        if args.table:
            targets = [args.table]
        elif args.layer == "silver":
            targets = SILVER_TABLES
        elif args.layer == "gold":
            targets = GOLD_TABLES
        else:
            targets = SILVER_TABLES + GOLD_TABLES

        logger.info("Starting maintenance for %d tables with %d-day retention", len(targets), args.retention_days)
        for tbl in targets:
            _maintain_table(
                spark=spark,
                table_name=tbl,
                retention_days=args.retention_days,
                do_compaction=not args.skip_compaction,
                do_expire=not args.skip_expire,
                do_orphans=not args.skip_orphans,
            )
        logger.info("Maintenance run completed for %d tables", len(targets))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
