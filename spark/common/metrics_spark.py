"""Spark Column versions of analytics/metrics.py (same definitions; NULL where denominator <= 0)."""
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

SUM_COLS = ["it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres", "renewable_kwh",
            "cost_inr", "co2e_gross_kg", "co2e_kg"]


def safe_ratio(num: Column, den: Column) -> Column:
    return F.when(den > 0, num / den)


def with_ratio_columns(df):
    """pue, wue, cue, cooling_share_pct, renewable_share_pct from SUM columns (never from averages)."""
    return (df
            .withColumn("pue", safe_ratio(F.col("total_kwh"), F.col("it_kwh")))
            .withColumn("wue", safe_ratio(F.col("water_litres"), F.col("it_kwh")))
            .withColumn("cue", safe_ratio(F.col("co2e_kg"), F.col("it_kwh")))
            .withColumn("cooling_share_pct", safe_ratio(F.col("cooling_kwh"), F.col("total_kwh")) * 100.0)
            .withColumn("renewable_share_pct", safe_ratio(F.col("renewable_kwh"), F.col("total_kwh")) * 100.0))


def sum_or_zero(col: str) -> Column:
    """pandas sums an all-NaN group to 0.0; mirror that so both engines agree."""
    return F.coalesce(F.sum(col), F.lit(0.0)).alias(col)
