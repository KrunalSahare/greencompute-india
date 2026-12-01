"""Spark job 7/8/9/11 - Silver -> Gold: hourly->daily, daily->monthly aggregation, metrics, Parquet export.

Writes (all Parquet):
  gold_daily_facility    partitioned by year, month     (facility x day)
  gold_monthly_facility  partitioned by year, month     (facility x month), built from DAILY rows
  gold_hourly_profile    unpartitioned                  (facility x weekday x hour)
  gold_daily_weather     unpartitioned                  (city x day)
  dim_facilities / dim_emission_factors / dim_tariffs    reference dimensions (typed)

Ratios are recomputed from summed numerators and denominators at every level.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window  # noqa: E402,F401
from pyspark.sql import functions as F  # noqa: E402

from common.schema import (DIM_EMISSION_FACTORS, DIM_FACILITIES, DIM_TARIFFS, GOLD_DAILY_FACILITY, GOLD_DAILY_WEATHER,  # noqa: E402
                           GOLD_HOURLY_PROFILE, GOLD_MONTHLY_FACILITY, SPARK_TIMESTAMP_FORMAT)
from spark.common.metrics_spark import SUM_COLS, sum_or_zero, with_ratio_columns  # noqa: E402
from spark.common.paths import Paths, add_common_args  # noqa: E402
from spark.common.session import get_spark  # noqa: E402

DIMS = ["facility_id", "city", "state", "cooling_type"]
_SPARK_TYPES = {"string": "string", "double": "double", "int": "int", "bigint": "bigint", "timestamp": "timestamp"}


def _conform(df, spec):
    """Select/cast columns in the table-spec order so Hive DDL and Parquet agree exactly."""
    return df.select(*[F.col(n).cast(_SPARK_TYPES[t]).alias(n) for n, t, *_ in list(spec.columns) + [(p[0], p[1]) for p in spec.partitions]])


def daily_facility(silver):
    d = silver.groupBy(*DIMS, "reading_date").agg(
        F.count("*").cast("int").alias("hours"), *[sum_or_zero(c) for c in SUM_COLS],
        F.avg("temperature_c").alias("avg_temperature_c"), F.avg("humidity_pct").alias("avg_humidity_pct"))
    d = d.withColumn("completeness_pct", F.col("hours") / 24.0 * 100.0)
    d = with_ratio_columns(d)
    d = (d.withColumn("year", F.substring("reading_date", 1, 4).cast("int"))
         .withColumn("month", F.substring("reading_date", 6, 2).cast("int")))
    return _conform(d, GOLD_DAILY_FACILITY)


def monthly_facility(daily):
    by = DIMS + ["year", "month"]
    m = daily.groupBy(*by).agg(
        F.countDistinct("reading_date").cast("int").alias("days"), F.sum("hours").cast("int").alias("hours"),
        *[sum_or_zero(c) for c in SUM_COLS],
        (F.sum(F.col("avg_temperature_c") * F.col("hours")) / F.sum(F.when(F.col("avg_temperature_c").isNotNull(), F.col("hours")))).alias("avg_temperature_c"),
        (F.sum(F.col("avg_humidity_pct") * F.col("hours")) / F.sum(F.when(F.col("avg_humidity_pct").isNotNull(), F.col("hours")))).alias("avg_humidity_pct"))
    days_in_month = F.dayofmonth(F.last_day(F.expr("make_date(year, month, 1)")))
    m = m.withColumn("completeness_pct", F.col("hours") / (days_in_month * 24.0) * 100.0)
    return _conform(with_ratio_columns(m), GOLD_MONTHLY_FACILITY)


def hourly_profile(silver):
    p = (silver.withColumn("day_of_week", ((F.dayofweek("ts") + 5) % 7) + 1)  # Spark: 1=Sunday -> ISO 1=Monday
         .groupBy("facility_id", "city", "day_of_week", F.col("hour").alias("hour_of_day"))
         .agg(F.count("*").cast("int").alias("samples"), F.avg("it_kwh").alias("avg_it_kwh"),
              F.avg("cooling_kwh").alias("avg_cooling_kwh"), F.avg("total_kwh").alias("avg_total_kwh")))
    p = p.withColumn("pue", F.when(F.col("avg_it_kwh") > 0, F.col("avg_total_kwh") / F.col("avg_it_kwh")))
    return _conform(p, GOLD_HOURLY_PROFILE)


def daily_weather(bronze_weather):
    w = (bronze_weather.withColumn("ts", F.to_timestamp("timestamp", SPARK_TIMESTAMP_FORMAT)).filter(F.col("ts").isNotNull())
         .withColumn("t", F.col("temperature_c").cast("double")).withColumn("h", F.col("humidity_pct").cast("double"))
         .withColumn("reading_date", F.date_format("ts", "yyyy-MM-dd")))
    d = w.groupBy("city", "reading_date").agg(
        F.avg("t").alias("avg_temperature_c"), F.min("t").alias("min_temperature_c"),
        F.max("t").alias("max_temperature_c"), F.avg("h").alias("avg_humidity_pct"))
    return _conform(d, GOLD_DAILY_WEATHER)


def _typed_dim(df, spec):
    return df.select(*[F.col(n).cast(_SPARK_TYPES[t]).alias(n) for n, t, *_ in spec.columns])


def run(spark, paths: Paths) -> dict:
    silver = spark.read.parquet(paths.silver("silver_readings"))
    daily = daily_facility(silver).cache()
    out = {}
    for name, df, parts in (("gold_daily_facility", daily, ["year", "month"]),
                            ("gold_monthly_facility", monthly_facility(daily), ["year", "month"]),
                            ("gold_hourly_profile", hourly_profile(silver), []),
                            ("gold_daily_weather", daily_weather(spark.read.parquet(paths.bronze("weather_hourly"))), []),
                            ("dim_facilities", _typed_dim(spark.read.parquet(paths.bronze("facilities")), DIM_FACILITIES), []),
                            ("dim_emission_factors", _typed_dim(spark.read.parquet(paths.bronze("emission_factors")), DIM_EMISSION_FACTORS), []),
                            ("dim_tariffs", _typed_dim(spark.read.parquet(paths.bronze("tariffs")), DIM_TARIFFS), [])):
        writer = (df.repartition(*parts) if parts else df.coalesce(1)).write.mode("overwrite")
        (writer.partitionBy(*parts) if parts else writer).parquet(paths.gold(name))
        out[name] = spark.read.parquet(paths.gold(name)).count()
        print(f"gold {name}: {out[name]:,} rows -> {paths.gold(name)}")
    daily.unpersist()
    return out


def main(argv=None) -> int:
    a = add_common_args(argparse.ArgumentParser(description=__doc__)).parse_args(argv)
    spark = get_spark("greencompute-gold-aggregate", a.master)
    try:
        run(spark, Paths.default(a.base_uri))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
