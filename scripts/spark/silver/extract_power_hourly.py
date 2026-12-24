"""Extract all 30-minute NSMO generation readings from Bronze reports."""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, explode, from_json, to_timestamp_ntz
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    MapType,
    StringType,
    StructField,
    StructType,
)

POWER_SCHEMA = StructType([
    StructField(
        "result",
        StructType([
            StructField(
                "data",
                ArrayType(
                    StructType([
                        StructField("tenDuLieu", StringType()),
                        StructField("congSuat", MapType(StringType(), DoubleType())),
                    ])
                ),
            )
        ]),
    )
])


def extract_power_hourly(bronze_df: DataFrame) -> DataFrame:
    """Extract all 48 readings/source from NSMO Power reports using Spark SQL from_json."""
    item = explode(from_json("raw", POWER_SCHEMA)["result"]["data"])
    return (
        bronze_df.select("bronze_key", "source_data_date", item.alias("item"))
        .select(
            "bronze_key",
            "source_data_date",
            col("item.tenDuLieu").alias("generation_source_name"),
            explode(col("item.congSuat")).alias("stamp", "generation_power_mw"),
        )
        .withColumn("observation_timestamp_local", to_timestamp_ntz(col("stamp")))
        .select(
            "bronze_key",
            "source_data_date",
            "generation_source_name",
            "observation_timestamp_local",
            "generation_power_mw",
        )
    )
