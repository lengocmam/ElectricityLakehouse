"""Extract all 30-minute NSMO generation readings from Bronze reports."""

from datetime import date, datetime
import hashlib
import json

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
)

EXTRACT_SCHEMA = StructType([
    StructField("bronze_key", StringType(), False),
    StructField("report_date", DateType(), False),
    StructField("generation_source_name", StringType(), True),
    StructField("source_timestamp_raw", StringType(), True),
    StructField("observation_timestamp_local", TimestampNTZType(), True),
    StructField("generation_power_mw", DoubleType(), True),
    StructField("source_payload_hash", StringType(), False),
    StructField("validation_error", StringType(), True),
])


def _extract_record(record):
    report_date = date.fromisoformat(record.source_data_date)
    digest = hashlib.sha256(record.raw.encode("utf-8")).hexdigest()
    try:
        payload = json.loads(record.raw)
        data = payload["result"]["data"]
        rows = [
            (
                record.bronze_key,
                report_date,
                item["tenDuLieu"],
                stamp,
                datetime.fromisoformat(stamp),
                float(power),
                digest,
                None,
            )
            for item in data
            for stamp, power in item["congSuat"].items()
        ]
        if not rows:
            return [(record.bronze_key, report_date, None, None, None, None, digest, "EMPTY_DATA")]
        return rows
    except Exception as exc:
        return [(record.bronze_key, report_date, None, None, None, None, digest, f"PARSE_ERROR:{exc}")]


def extract_power_hourly(bronze_df: DataFrame) -> DataFrame:
    """Extract all 48 readings/source from NSMO Power reports."""
    return bronze_df.sparkSession.createDataFrame(
        bronze_df.rdd.flatMap(_extract_record), EXTRACT_SCHEMA
    )
