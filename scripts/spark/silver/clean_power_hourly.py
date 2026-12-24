"""Clean and validate NSMO power hourly readings."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, to_date

from silver.silver_utils import add_dq, normalize_text


def clean_power_hourly(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Normalize NSMO power readings and split valid and rejected rows."""
    prepared = (
        df.withColumn("report_date", to_date("source_data_date"))
        .withColumn("generation_source_name", normalize_text(col("generation_source_name")))
        .withColumn("data_date", to_date("observation_timestamp_local"))
        .select(
            "bronze_key",
            "report_date",
            "generation_source_name",
            "observation_timestamp_local",
            "generation_power_mw",
            "data_date",
        )
    )
    return add_dq(
        prepared,
        key_name="generation_mix_key",
        key_columns=["generation_source_name", "observation_timestamp_local"],
        hash_columns=[
            "report_date",
            "generation_source_name",
            "observation_timestamp_local",
            "generation_power_mw",
        ],
        required_columns={
            "bronze_key": "BRONZE_KEY_NULL",
            "report_date": "REPORT_DATE_NULL",
            "generation_source_name": "SOURCE_NULL",
            "observation_timestamp_local": "EVENT_TIME_NULL",
            "generation_power_mw": "POWER_NULL",
        },
        business_conditions=[
            (col("generation_source_name") == "", "SOURCE_EMPTY"),
        ],
        range_conditions=[
            (col("generation_power_mw") < 0, "POWER_NEGATIVE"),
        ],
        dedup_order_by=[col("bronze_key").desc()],
    )
