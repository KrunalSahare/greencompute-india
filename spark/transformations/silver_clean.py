"""Spark job 2/3/4/5/6 - Bronze -> Silver: cleaning, missing/invalid handling, duplicates, unit validation, joins.

Implements the SAME rules, thresholds (common/dq_rules.py) and flag order as pipeline/cleaning.py:

  1 invalid timestamp -> reject          2 duplicate (facility_id, ts) -> drop      3 unknown facility -> reject
  4 Wh->kWh unit correction              5 invalid values -> NULL + flag            6 energy reconciliation / derivation
  7 water imputation (facility ratio)    8 weather imputation via join              9 renewable clip / assume zero
 10 tariff fill from table              11 enrichment (emission factor, cost, gross/net CO2e)

Distributed-processing notes: no Python UDFs, no toPandas(), and collect() only for a 3-row reject-count aggregate; reference tables are
broadcast-joined; Silver is written partitioned by year/month (queries and Hive partition pruning
filter on time; one partition per month keeps files large enough for HDFS but prunable).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common.dq_rules import DEFAULT_RULES, DQRules  # noqa: E402
from common.schema import (ENERGY_COLUMNS, READING_COLUMNS, SILVER_READINGS, SPARK_TIMESTAMP_FORMAT)  # noqa: E402
from spark.common.paths import Paths, add_common_args  # noqa: E402
from spark.common.session import get_spark  # noqa: E402

NUM = {"it_kwh": "it", "cooling_kwh": "cool", "other_kwh": "oth", "total_kwh": "tot", "water_litres": "wat",
       "renewable_kwh": "ren", "temperature_c": "temp", "humidity_pct": "hum", "tariff_inr_per_kwh": "tar"}


def _b(expr):
    """NULL -> False (pandas comparisons with NaN are False)."""
    return F.coalesce(expr, F.lit(False))


def _num(col: str):
    c = F.col(col).cast("double")
    return F.nanvl(c, F.lit(None).cast("double"))  # NaN -> NULL


def _reject(df, reason: str):
    return df.select(*[F.col(c) for c in READING_COLUMNS]).withColumn("reject_reason", F.lit(reason))


def clean(spark, paths: Paths, rules: DQRules = DEFAULT_RULES) -> dict:
    r = rules
    raw = spark.read.parquet(paths.bronze("energy_readings")).select(*READING_COLUMNS)
    stats: dict = {"rows_in": raw.count(), "rejects": {}, "flags": {}}

    # ---- reference tables (small -> broadcast) -------------------------------------------------
    fac = (spark.read.parquet(paths.bronze("facilities"))
           .select("facility_id", _num("it_capacity_kw").alias("it_capacity_kw"), F.col("city").alias("f_city"),
                   F.col("state").alias("f_state"), F.col("cooling_type").alias("f_cooling"))
           .dropDuplicates(["facility_id"]))
    weather = (spark.read.parquet(paths.bronze("weather_hourly"))
               .withColumn("ts", F.to_timestamp("timestamp", SPARK_TIMESTAMP_FORMAT)).filter(F.col("ts").isNotNull())
               .select("city", "ts", _num("temperature_c").alias("w_temp"), _num("humidity_pct").alias("w_hum"))
               .dropDuplicates(["city", "ts"]))
    tariffs = (spark.read.parquet(paths.bronze("tariffs"))
               .select("state", F.col("year").cast("int").alias("year"), _num("tariff_inr_per_kwh").alias("t_base"))
               .dropDuplicates(["state", "year"]))
    ef = spark.read.parquet(paths.bronze("emission_factors")).select(
        F.col("geography"), F.col("year").cast("int").alias("year"), _num("ef_kgco2e_per_kwh").alias("v"), F.col("unit"))
    unit_factor = (F.when(F.lower(F.regexp_replace("unit", " ", "")).isin("kgco2e/kwh", "tco2e/mwh"), 1.0)
                   .when(F.lower(F.regexp_replace("unit", " ", "")).isin("gco2e/kwh", "tco2e/gwh", "kgco2e/mwh"), 1e-3)
                   .when(F.lower(F.regexp_replace("unit", " ", "")) == "lbco2e/mwh", 0.45359237e-3))
    ef = ef.withColumn("ef", F.col("v") * unit_factor)
    state_ef = ef.select(F.col("geography").alias("state"), "year", F.col("ef").alias("ef_state")).dropDuplicates(["state", "year"])
    india_ef = ef.filter(F.col("geography") == "India").select("year", F.col("ef").alias("ef_india")).dropDuplicates(["year"])
    cooling_default = (spark.read.parquet(paths.bronze("cooling_systems"))
                       .select(F.col("cooling_type").alias("c_type"), _num("water_l_per_it_kwh").alias("water_default"))
                       .dropDuplicates(["c_type"]))

    # ---- 1. timestamps ---------------------------------------------------------------------------
    df = raw.withColumn("ts", F.to_timestamp("timestamp", SPARK_TIMESTAMP_FORMAT))
    bad_ts = df["ts"].isNull() | (df["ts"] < F.lit(r.min_ts).cast("timestamp")) | (df["ts"] >= F.lit(r.max_ts).cast("timestamp"))
    rejects = _reject(df.filter(bad_ts), "invalid_timestamp")
    df = df.filter(~bad_ts)
    for raw_col, short in NUM.items():
        df = df.withColumn(short, _num(raw_col))

    # ---- 2. duplicates ---------------------------------------------------------------------------
    before = df.count()
    df = df.dropDuplicates(["facility_id", "ts"])
    stats["duplicates_removed"] = before - df.count()

    # ---- 3. facility metadata ----------------------------------------------------------------------
    df = df.join(F.broadcast(fac), "facility_id", "left")
    unknown = df["it_capacity_kw"].isNull()
    rejects = rejects.unionByName(_reject(df.filter(unknown), "unknown_facility"))
    df = (df.filter(~unknown).withColumn("city", F.col("f_city")).withColumn("state", F.col("f_state"))
          .withColumn("cooling_type", F.col("f_cooling")))
    cap = F.col("it_capacity_kw")

    # ---- 4. unit validation ------------------------------------------------------------------------
    unit_err = _b((F.col("it") > r.it_max_x_cap * cap) & (F.col("it") / r.unit_factor <= r.it_max_x_cap * cap))
    for c in ("it", "cool", "oth", "tot"):
        df = df.withColumn(c, F.when(unit_err, F.col(c) / r.unit_factor).otherwise(F.col(c)))
    df = df.withColumn("f_unit_corrected", unit_err)

    # ---- 5. invalid values ---------------------------------------------------------------------------
    def bad(col, hi):
        v = F.col(col)
        return v.isNull() | (v < 0) | (v > hi)

    df = (df.withColumn("inv_it", bad("it", r.it_max_x_cap * cap)).withColumn("inv_cool", bad("cool", r.cooling_max_x_cap * cap))
          .withColumn("inv_oth", bad("oth", r.other_max_x_cap * cap)).withColumn("inv_tot", bad("tot", r.total_max_x_cap * cap))
          .withColumn("inv_wat", bad("wat", r.water_max_per_kw * cap))
          .withColumn("inv_temp", F.col("temp").isNull() | (F.col("temp") < r.temperature_range[0]) | (F.col("temp") > r.temperature_range[1]))
          .withColumn("inv_hum", F.col("hum").isNull() | (F.col("hum") < r.humidity_range[0]) | (F.col("hum") > r.humidity_range[1])))
    for c, inv in (("it", "inv_it"), ("cool", "inv_cool"), ("oth", "inv_oth"), ("tot", "inv_tot"), ("wat", "inv_wat")):
        df = df.withColumn(c, F.when(F.col(inv), F.lit(None).cast("double")).otherwise(F.col(c)))

    # ---- 6. energy reconciliation ---------------------------------------------------------------------
    it, cool, oth, tot = (F.col(c) for c in ("it", "cool", "oth", "tot"))
    n_null = F.col("inv_it").cast("int") + F.col("inv_cool").cast("int") + F.col("inv_oth").cast("int")
    df = df.withColumn("ssum", it + cool + oth)
    tol = F.greatest(F.lit(r.total_tol_abs), F.lit(r.total_tol_pct) * F.col("ssum"))
    df = (df.withColumn("case0", n_null == 0).withColumn("case1", (n_null == 1) & ~F.col("inv_tot"))
          .withColumn("f_total_derived", F.col("case0") & F.col("inv_tot"))
          .withColumn("f_total_reconciled", F.col("case0") & ~F.col("inv_tot") & _b(F.abs(tot - F.col("ssum")) > tol))
          .withColumn("f_it_derived", F.col("case1") & F.col("inv_it"))
          .withColumn("f_cooling_derived", F.col("case1") & F.col("inv_cool"))
          .withColumn("f_other_derived", F.col("case1") & F.col("inv_oth")))
    df = (df.withColumn("n_it", F.when(F.col("f_it_derived"), tot - cool - oth).otherwise(it))
          .withColumn("n_cool", F.when(F.col("f_cooling_derived"), tot - it - oth).otherwise(cool))
          .withColumn("n_oth", F.when(F.col("f_other_derived"), tot - it - cool).otherwise(oth))
          .withColumn("n_tot", F.when(F.col("f_total_derived") | F.col("f_total_reconciled"), F.col("ssum")).otherwise(tot)))
    negative = _b((F.col("f_it_derived") & (F.col("n_it") < 0)) | (F.col("f_cooling_derived") & (F.col("n_cool") < 0))
                  | (F.col("f_other_derived") & (F.col("n_oth") < 0)))
    unrecoverable = ~(F.col("case0") | F.col("case1")) | negative
    rejects = rejects.unionByName(_reject(df.filter(unrecoverable), "unrecoverable_energy"))
    df = (df.filter(~unrecoverable).withColumn("it", F.col("n_it")).withColumn("cool", F.col("n_cool"))
          .withColumn("oth", F.col("n_oth")).withColumn("tot", F.col("n_tot")))

    # ---- 7. water imputation: facility mean L/IT-kWh over valid rows, else cooling-type default -------------
    w_ratio = (df.groupBy("facility_id")
               .agg(F.sum(F.when(~F.col("inv_wat"), F.col("wat"))).alias("w_sum"),
                    F.sum(F.when(~F.col("inv_wat"), F.col("it"))).alias("i_sum"))
               .select("facility_id", F.when(F.col("i_sum") > 0, F.col("w_sum") / F.col("i_sum")).alias("fac_ratio")))
    df = (df.join(F.broadcast(w_ratio), "facility_id", "left").join(F.broadcast(cooling_default), F.col("cooling_type") == F.col("c_type"), "left")
          .withColumn("wat", F.when(F.col("inv_wat"), F.col("it") * F.coalesce(F.col("fac_ratio"), F.col("water_default"))).otherwise(F.col("wat")))
          .withColumn("f_water_imputed", F.col("inv_wat")))

    # ---- 8. weather imputation (join on city + hour) -------------------------------------------------------------
    df = (df.join(F.broadcast(weather), ["city", "ts"], "left")
          .withColumn("temp", F.when(F.col("inv_temp"), F.col("w_temp")).otherwise(F.col("temp")))
          .withColumn("hum", F.when(F.col("inv_hum"), F.col("w_hum")).otherwise(F.col("hum")))
          .withColumn("f_weather_imputed", (F.col("inv_temp") & F.col("w_temp").isNotNull()) | (F.col("inv_hum") & F.col("w_hum").isNotNull())))

    # ---- 9. renewable -------------------------------------------------------------------------------------------------
    ren_missing = F.col("ren").isNull() | (F.col("ren") < 0)
    df = (df.withColumn("f_renewable_assumed_zero", ren_missing)
          .withColumn("f_renewable_clipped", ~ren_missing & (F.col("ren") > F.col("tot") + 1e-9))
          .withColumn("ren", F.when(ren_missing, F.lit(0.0)).when(F.col("ren") > F.col("tot") + 1e-9, F.col("tot")).otherwise(F.col("ren"))))

    # ---- 10. tariff + 11. enrichment ---------------------------------------------------------------------------------
    df = (df.withColumn("year", F.year("ts")).withColumn("month", F.month("ts"))
          .join(F.broadcast(tariffs), ["state", "year"], "left")
          .withColumn("tariff_bad", F.col("tar").isNull() | (F.col("tar") <= 0))
          .withColumn("tar", F.when(F.col("tariff_bad"), F.col("t_base")).otherwise(F.col("tar")))
          .withColumn("f_tariff_filled", F.col("tariff_bad"))
          .join(F.broadcast(state_ef), ["state", "year"], "left").join(F.broadcast(india_ef), ["year"], "left")
          .withColumn("ef_kgco2e_per_kwh", F.coalesce(F.col("ef_state"), F.col("ef_india"))))
    efc, totc = F.col("ef_kgco2e_per_kwh"), F.col("tot")
    df = (df.withColumn("cost_inr", F.when(F.col("tar").isNotNull(), totc * F.col("tar")))
          .withColumn("co2e_gross_kg", F.when(efc.isNotNull(), totc * efc))
          .withColumn("co2e_kg", F.when(efc.isNotNull(), F.greatest(totc - F.col("ren"), F.lit(0.0)) * efc)))

    # ---- flags ---------------------------------------------------------------------------------------------------------
    flag_cols = {"unit_corrected": "f_unit_corrected", "invalid_it": "inv_it", "invalid_cooling": "inv_cool",
                 "invalid_other": "inv_oth", "invalid_total": "inv_tot", "invalid_water": "inv_wat",
                 "invalid_temperature": "inv_temp", "invalid_humidity": "inv_hum", "it_derived": "f_it_derived",
                 "cooling_derived": "f_cooling_derived", "other_derived": "f_other_derived",
                 "total_derived": "f_total_derived", "total_reconciled": "f_total_reconciled",
                 "water_imputed": "f_water_imputed", "weather_imputed": "f_weather_imputed",
                 "renewable_assumed_zero": "f_renewable_assumed_zero", "renewable_clipped": "f_renewable_clipped",
                 "tariff_filled": "f_tariff_filled"}
    assert list(flag_cols) == r.flag_order, "flag order must match common/dq_rules.FLAG_ORDER"
    flags = F.concat_ws(",", *[F.when(F.col(flag_cols[n]), F.lit(n)) for n in r.flag_order])
    silver = (df.withColumn("dq_flags", flags)
              .withColumn("reading_date", F.date_format("ts", "yyyy-MM-dd")).withColumn("hour", F.hour("ts"))
              .select("facility_id", "ts", "reading_date", "hour", "city", "state", "cooling_type",
                      F.col("it").alias("it_kwh"), F.col("cool").alias("cooling_kwh"), F.col("oth").alias("other_kwh"),
                      F.col("tot").alias("total_kwh"), F.col("wat").alias("water_litres"), F.col("ren").alias("renewable_kwh"),
                      F.col("temp").alias("temperature_c"), F.col("hum").alias("humidity_pct"),
                      F.col("tar").alias("tariff_inr_per_kwh"), "ef_kgco2e_per_kwh", "cost_inr", "co2e_gross_kg", "co2e_kg",
                      "data_source", "dq_flags", "year", "month"))
    assert silver.columns == SILVER_READINGS.column_names + SILVER_READINGS.partition_names

    silver = silver.persist(StorageLevel.MEMORY_AND_DISK)
    (silver.repartition("year", "month").write.mode("overwrite").partitionBy("year", "month").parquet(paths.silver("silver_readings")))
    rejects.coalesce(1).write.mode("overwrite").parquet(paths.silver("silver_rejects"))

    flag_aggs = [F.sum(F.when(F.array_contains(F.split(F.col("dq_flags"), ","), n), 1).otherwise(0)).alias(n) for n in r.flag_order]
    row = silver.agg(F.count("*").alias("rows_out"), F.sum(F.when(F.col("dq_flags") != "", 1).otherwise(0)).alias("rows_with_flags"),
                     *flag_aggs).first().asDict()
    silver.unpersist()
    rej = {x["reject_reason"]: x["n"] for x in spark.read.parquet(paths.silver("silver_rejects")).groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    stats.update(rows_out=row.pop("rows_out"), rows_with_flags=row.pop("rows_with_flags") or 0,
                 flags={k: int(v) for k, v in row.items() if v}, rejects={k: rej.get(k, 0) for k in ("invalid_timestamp", "unknown_facility", "unrecoverable_energy")})
    stats["rows_rejected"] = sum(stats["rejects"].values())
    spark.createDataFrame([(json.dumps(stats),)], ["json"]).coalesce(1).write.mode("overwrite").text(paths.dq("silver_stats"))
    print(json.dumps(stats, indent=2))
    return stats


def main(argv=None) -> int:
    a = add_common_args(argparse.ArgumentParser(description=__doc__)).parse_args(argv)
    spark = get_spark("greencompute-silver-clean", a.master)
    try:
        clean(spark, Paths.default(a.base_uri))
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
