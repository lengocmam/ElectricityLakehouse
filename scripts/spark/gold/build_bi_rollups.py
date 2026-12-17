"""Build Pre-aggregated BI Rollup Tables in Gold Layer for High-Performance Dashboards."""
import argparse
import os
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import avg, col, lit, lower, max, round, sin, sum, when

from utils.spark import create_spark_session
from utils.logging import create_logger

logger = create_logger(__name__)


def _build_dashboard1_supply_demand_rollup(spark: SparkSession) -> DataFrame:
    """Build pre-aggregated rollup for Dashboard 1 (Supply-Demand & Energy Transition)."""
    logger.info("Computing Dashboard 1 Rollup (Supply-Demand & Energy Transition)...")

    load_df = spark.table("nessie.gold.fact_load_hourly")
    date_df = spark.table("nessie.gold.dim_date")
    time_df = spark.table("nessie.gold.dim_time")
    region_df = spark.table("nessie.gold.dim_region")
    gen_df = spark.table("nessie.gold.fact_generation_daily")
    source_df = spark.table("nessie.gold.dim_energy_source")

    joined_load = (
        load_df.alias("l")
        .join(date_df.alias("d"), col("l.date_key") == col("d.date_key"), "inner")
        .join(time_df.alias("t"), col("l.time_key") == col("t.time_key"), "inner")
        .join(region_df.alias("r"), col("l.region_key") == col("r.region_key"), "inner")
        .groupBy(
            "l.date_key",
            "d.full_date",
            "d.month",
            "d.season",
            "d.is_weekend",
            "t.hour",
        )
        .agg(
            sum("l.load_mw").alias("national_load_mw"),
            sum(when(lower(col("r.region_name")) == "north", col("l.load_mw")).otherwise(0)).alias("north_load_mw"),
            sum(when(lower(col("r.region_name")) == "central", col("l.load_mw")).otherwise(0)).alias("central_load_mw"),
            sum(when(lower(col("r.region_name")) == "south", col("l.load_mw")).otherwise(0)).alias("south_load_mw"),
        )
    )

    gen_summary = (
        gen_df.alias("g")
        .join(source_df.alias("s"), col("g.energy_source_key") == col("s.energy_source_key"), "inner")
        .groupBy("g.date_key")
        .agg(
            sum("g.generation_mwh").alias("total_generation_mwh"),
            sum(when(col("s.renewable_flag") == True, col("g.generation_mwh")).otherwise(0)).alias("renewable_generation_mwh"),
            sum(when(lower(col("s.source_code")) == "solar", col("g.generation_mwh")).otherwise(0)).alias("solar_generation_mwh"),
            sum(when(lower(col("s.source_code")) == "wind", col("g.generation_mwh")).otherwise(0)).alias("wind_generation_mwh"),
            sum(when(lower(col("s.source_code")) == "hydro", col("g.generation_mwh")).otherwise(0)).alias("hydro_generation_mwh"),
            sum(when(lower(col("s.source_code")) == "coal", col("g.generation_mwh")).otherwise(0)).alias("coal_generation_mwh"),
            sum(when(lower(col("s.source_code")) == "gas", col("g.generation_mwh")).otherwise(0)).alias("gas_generation_mwh"),
        )
        .withColumn(
            "renewable_share_pct",
            round(col("renewable_generation_mwh") * 100.0 / when(col("total_generation_mwh") > 0, col("total_generation_mwh")).otherwise(1.0), 2)
        )
    )

    result = (
        joined_load.alias("jl")
        .join(gen_summary.alias("gs"), col("jl.date_key") == col("gs.date_key"), "left")
        .withColumn("avg_hourly_generation_mw", round(col("gs.total_generation_mwh") / 24.0, 1))
        .withColumn("avg_hourly_solar_mw", round(col("gs.solar_generation_mwh") / 24.0, 1))
        .withColumn("avg_hourly_wind_mw", round(col("gs.wind_generation_mwh") / 24.0, 1))
        .withColumn("avg_hourly_hydro_mw", round(col("gs.hydro_generation_mwh") / 24.0, 1))
        .withColumn("avg_hourly_coal_mw", round(col("gs.coal_generation_mwh") / 24.0, 1))
        .withColumn("avg_hourly_gas_mw", round(col("gs.gas_generation_mwh") / 24.0, 1))
        .withColumn(
            "solar_hourly_shape_mw",
            when(
                (col("jl.hour") >= 6) & (col("jl.hour") <= 18),
                (col("gs.solar_generation_mwh") * 1.8 / 12.0) * sin(lit(3.14159) * (col("jl.hour") - 6) / 12.0)
            ).otherwise(0.0)
        )
        .withColumn(
            "net_load_mw",
            round(col("jl.national_load_mw") - col("solar_hourly_shape_mw") - (col("gs.wind_generation_mwh") / 24.0), 1)
        )
        .drop("solar_hourly_shape_mw")
        .orderBy("jl.date_key", "jl.hour")
    )

    return result


def _build_dashboard2_climate_hydro_rollup(spark: SparkSession) -> DataFrame:
    """Build pre-aggregated rollup for Dashboard 2 (Climate, Hydropower & Water Security)."""
    logger.info("Computing Dashboard 2 Rollup (Climate, Hydropower & Water Security)...")

    hydro_df = spark.table("nessie.gold.fact_hydro_status")
    plant_df = spark.table("nessie.gold.dim_plant")
    date_df = spark.table("nessie.gold.dim_date")
    weather_df = spark.table("nessie.gold.fact_weather_hourly")
    loc_df = spark.table("nessie.gold.dim_location")
    load_df = spark.table("nessie.gold.fact_load_hourly")
    gen_df = spark.table("nessie.gold.fact_generation_daily")
    source_df = spark.table("nessie.gold.dim_energy_source")

    hydro_enriched = (
        hydro_df.alias("h")
        .join(plant_df.alias("p"), col("h.plant_key") == col("p.plant_key"), "inner")
        .join(date_df.alias("d"), col("h.date_key") == col("d.date_key"), "inner")
        .select(
            col("h.date_key"),
            col("d.full_date"),
            col("d.month"),
            col("d.season"),
            col("p.plant_key"),
            col("p.plant_name"),
            col("p.river_basin"),
            col("h.upstream_water_level_m"),
            col("h.normal_water_level_m"),
            col("h.dead_water_level_m"),
            col("h.reservoir_inflow_m3_per_s"),
            col("h.total_discharge_m3_per_s"),
            col("h.spillway_discharge_m3_per_s"),
            col("h.powerhouse_discharge_m3_per_s"),
            col("h.deep_discharge_gate_count"),
            col("h.surface_discharge_gate_count"),
            (col("h.deep_discharge_gate_count") + col("h.surface_discharge_gate_count")).alias("total_gates_open"),
        )
        .withColumn(
            "useful_capacity_pct",
            round(
                (col("upstream_water_level_m") - col("dead_water_level_m")) * 100.0 /
                when((col("normal_water_level_m") - col("dead_water_level_m")) > 0, 
                     (col("normal_water_level_m") - col("dead_water_level_m"))).otherwise(1.0),
                1
            )
        )
        .withColumn(
            "reservoir_alert_status",
            when(col("total_gates_open") > 0, lit("Đang xả lũ"))
            .when(col("upstream_water_level_m") >= (col("normal_water_level_m") - 1.5), lit("Mực nước cao / Đầy hồ"))
            .when(col("upstream_water_level_m") <= (col("dead_water_level_m") + 3.0), lit("Nguy cơ kiệt nước"))
            .otherwise(lit("Vận hành bình thường"))
        )
    )

    weather_daily = (
        weather_df.alias("w")
        .join(loc_df.alias("l"), col("w.location_key") == col("l.location_key"), "inner")
        .groupBy("w.date_key")
        .agg(
            round(avg("w.temperature_2m"), 1).alias("national_avg_temp_c"),
            round(max("w.temperature_2m"), 1).alias("national_max_temp_c"),
            round(avg("w.apparent_temperature"), 1).alias("national_apparent_temp_c"),
            round(avg("w.relative_humidity_2m"), 1).alias("national_humidity_pct"),
            round(sum("w.precipitation"), 1).alias("national_precipitation_mm"),
            round(avg("w.shortwave_radiation"), 1).alias("national_solar_radiation_w_m2"),
        )
    )

    load_daily = (
        load_df.groupBy("date_key").agg(
            max("daily_peak_load_mw").alias("peak_load_mw"),
            avg("daily_avg_load_mw").alias("avg_load_mw")
        )
    )

    solar_daily = (
        gen_df.alias("g")
        .join(source_df.alias("s"), col("g.energy_source_key") == col("s.energy_source_key"), "inner")
        .filter(lower(col("s.source_code")) == "solar")
        .groupBy("g.date_key")
        .agg(sum("g.generation_mwh").alias("solar_generation_mwh"))
    )

    result = (
        hydro_enriched.alias("he")
        .join(weather_daily.alias("wd"), col("he.date_key") == col("wd.date_key"), "left")
        .join(load_daily.alias("ld"), col("he.date_key") == col("ld.date_key"), "left")
        .join(solar_daily.alias("sd"), col("he.date_key") == col("sd.date_key"), "left")
        .orderBy("he.date_key", "he.plant_name")
    )

    return result


def _save_rollup_table(spark: SparkSession, df: DataFrame, table_name: str) -> None:
    """Save pre-aggregated DataFrame as an optimized Iceberg table in nessie.gold."""
    full_table_name = f"nessie.gold.{table_name}"
    count = df.count()
    logger.info(f"Writing {count} rows to {full_table_name}...")

    if spark.catalog.tableExists(full_table_name):
        df.writeTo(full_table_name).overwrite(lit(True))
    else:
        df.writeTo(full_table_name)\
            .tableProperty("write.format.default", "parquet")\
            .tableProperty("format-version", "2")\
            .using("iceberg")\
            .create()

    logger.info(f"  [✓] Materialized {full_table_name} successfully.")


def main():
    parser = argparse.ArgumentParser(description="Build Pre-aggregated BI Rollup Tables for Dashboards")
    parser.add_argument("--dashboard", choices=["all", "d1", "d2"], default="all", help="Target dashboard rollups")
    args = parser.parse_args()

    spark = create_spark_session("lakehouse_bi_rollups")
    spark.sparkContext.setLogLevel("WARN")

    try:
        if args.dashboard in ("all", "d1"):
            d1_df = _build_dashboard1_supply_demand_rollup(spark)
            _save_rollup_table(spark, d1_df, "agg_dashboard1_supply_demand_hourly")

        if args.dashboard in ("all", "d2"):
            d2_df = _build_dashboard2_climate_hydro_rollup(spark)
            _save_rollup_table(spark, d2_df, "agg_dashboard2_climate_hydro_daily")

        logger.info("\n>>> ALL DASHBOARD ROLLUPS BUILT SUCCESSFULLY! <<<")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
