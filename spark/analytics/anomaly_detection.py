"""Spark job 10 - anomaly detection with window functions.

Same method and parameters as analytics/anomaly_detection.py (common/anomaly_params.py):
the baseline for an observation is mean / sample-stddev over the previous <= 7 rows of the same
facility and hour-of-day (Window.partitionBy(facility, hour).orderBy(ts).rowsBetween(-7, -1)),
requiring >= min_periods non-null values; z = (x - mean) / max(std, floor * |mean|).
Missing hours are found with lag() over each facility's time-ordered readings.

Explanation text is generated with Spark string functions, so number formatting can differ
slightly from the pandas engine; the (facility, event_ts, anomaly_type) set is what is compared.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.anomaly_params import DEFAULT_PARAMS, SERIES, AnomalyParams  # noqa: E402
from common.schema import GOLD_ANOMALIES  # noqa: E402
from spark.common.paths import Paths, add_common_args  # noqa: E402
from spark.common.session import get_spark  # noqa: E402

TS_FMT = "yyyy-MM-dd HH:mm:ss"


def detect(silver, p: AnomalyParams = DEFAULT_PARAMS):
    df = (silver.select("facility_id", "city", "ts", "hour", "it_kwh", "cooling_kwh", "total_kwh", "water_litres")
          .withColumn("pue", F.when(F.col("it_kwh") > 0, F.col("total_kwh") / F.col("it_kwh")))
          .withColumn("cooling_ratio", F.when(F.col("it_kwh") > 0, F.col("cooling_kwh") / F.col("it_kwh")))
          .withColumn("water_per_it_kwh", F.when(F.col("it_kwh") > 0, F.col("water_litres") / F.col("it_kwh"))))
    w = Window.partitionBy("facility_id", "hour").orderBy("ts").rowsBetween(-p.window, -1)
    for _, col in SERIES:
        n = F.count(col).over(w)
        eff = F.greatest(F.stddev(col).over(w), F.lit(p.floor_for(col)) * F.abs(F.avg(col).over(w)))
        df = (df.withColumn(f"{col}_mean", F.when(n >= p.min_periods, F.avg(col).over(w)))
              .withColumn(f"{col}_std", F.when(n >= p.min_periods, eff))
              .withColumn(f"{col}_z", F.when((n >= p.min_periods) & (eff > 0), (F.col(col) - F.avg(col).over(w)) / eff)))
    df = df.cache()

    parts = []
    for kind, col in SERIES:
        z, mean, std = F.col(f"{col}_z"), F.col(f"{col}_mean"), F.col(f"{col}_std")
        pue_abs = (F.col(col) > p.pue_max) if kind == "high_pue" else F.lit(False)
        hit = F.coalesce(z >= p.z_threshold, F.lit(False)) | F.coalesce(pue_abs, F.lit(False))
        severity = (F.when(F.coalesce(z >= p.z_critical, F.lit(False)), "critical")
                    .when(F.coalesce(z >= p.z_high, F.lit(False)) | F.coalesce(pue_abs, F.lit(False)), "high")
                    .otherwise("warning"))
        relative = F.concat_ws(" ", F.lit(col), F.round(F.col(col), 3).cast("string"), F.lit("is"), F.round(z, 1).cast("string"),
                               F.lit("std devs above the same-hour baseline"), F.round(mean, 3).cast("string"),
                               F.lit(f"(previous {p.window} days)"))
        absolute = F.concat_ws(" ", F.lit(col), F.round(F.col(col), 3).cast("string"), F.lit(f"exceeds the PUE limit {p.pue_max:.2f}"))
        explanation = F.when(F.coalesce(pue_abs, F.lit(False)) & ~F.coalesce(z >= p.z_threshold, F.lit(False)), absolute).otherwise(relative)
        parts.append(df.filter(hit).select(
            "facility_id", "city", F.date_format("ts", TS_FMT).alias("event_ts"), F.lit(kind).alias("anomaly_type"),
            F.lit(col).alias("metric"), F.col(col).alias("observed"), mean.alias("baseline_mean"), std.alias("baseline_std"),
            z.alias("zscore"), severity.alias("severity"), explanation.alias("explanation")))

    w2 = Window.partitionBy("facility_id").orderBy("ts")
    gaps = (silver.select("facility_id", "city", "ts").withColumn("prev_ts", F.lag("ts").over(w2))
            .withColumn("missing", F.round((F.unix_timestamp("ts") - F.unix_timestamp("prev_ts")) / 3600.0 - 1.0))
            .filter(F.col("missing") >= 1)
            .select("facility_id", "city", F.date_format(F.col("prev_ts") + F.expr("INTERVAL 1 HOUR"), TS_FMT).alias("event_ts"),
                    F.lit("missing_readings").alias("anomaly_type"), F.lit("hourly_gap").alias("metric"),
                    F.col("missing").alias("observed"), F.lit(None).cast("double").alias("baseline_mean"),
                    F.lit(None).cast("double").alias("baseline_std"), F.lit(None).cast("double").alias("zscore"),
                    F.when(F.col("missing") >= p.gap_critical_hours, "critical").when(F.col("missing") >= p.gap_high_hours, "high")
                    .otherwise("warning").alias("severity"),
                    F.concat(F.col("missing").cast("int").cast("string"), F.lit(" consecutive hourly reading(s) missing")).alias("explanation")))
    parts.append(gaps)
    out = parts[0]
    for extra in parts[1:]:
        out = out.unionByName(extra)
    return out.select(*GOLD_ANOMALIES.column_names)


def run(spark, paths: Paths, params: AnomalyParams = DEFAULT_PARAMS) -> int:
    result = detect(spark.read.parquet(paths.silver("silver_readings")), params)
    result.coalesce(1).write.mode("overwrite").parquet(paths.gold("gold_anomalies"))
    n = spark.read.parquet(paths.gold("gold_anomalies")).count()
    print(f"gold_anomalies: {n:,} rows -> {paths.gold('gold_anomalies')}")
    return n


def main(argv=None) -> int:
    a = add_common_args(argparse.ArgumentParser(description=__doc__)).parse_args(argv)
    spark = get_spark("greencompute-anomaly-detection", a.master)
    try:
        run(spark, Paths.default(a.base_uri))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
