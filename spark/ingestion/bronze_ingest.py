"""Spark job 1 - ingest raw files from HDFS into the Bronze layer.

Bronze = Parquet snapshot of the raw data, every business column kept as STRING (nothing is
parsed, dropped or repaired here) plus ingestion metadata. Typing and validation happen in Silver.

HDFS layout read:   <base>/raw/<dataset>/*.{csv|jsonl|parquet}
HDFS layout written: <base>/processed/bronze/<dataset>/  (Parquet, snappy)
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from common.schema import RAW_DATASETS  # noqa: E402
from spark.common.paths import Paths, add_common_args  # noqa: E402
from spark.common.session import get_spark  # noqa: E402

BIG_DATASETS = ("energy_readings", "weather_hourly")  # honour --format; reference tables are always CSV


def read_raw(spark, path: str, columns: list[str], fmt: str):
    if fmt == "csv":
        df = spark.read.option("header", True).option("inferSchema", False).option("mode", "PERMISSIVE").csv(path)
    elif fmt == "json":
        schema = StructType([StructField(c, StringType(), True) for c in columns])
        df = spark.read.schema(schema).json(path)
    elif fmt == "parquet":
        df = spark.read.parquet(path)
    else:
        raise ValueError(f"unsupported format {fmt!r}")
    return df.select(*[F.col(c).cast("string").alias(c) for c in columns])  # fails fast if a column is missing


def run(spark, paths: Paths, fmt: str = "csv") -> dict:
    counts = {}
    for dataset, columns in RAW_DATASETS.items():
        ds_fmt = fmt if dataset in BIG_DATASETS else "csv"
        df = (read_raw(spark, paths.raw(dataset), columns, ds_fmt)
              .withColumn("_source_file", F.input_file_name())
              .withColumn("_ingest_ts", F.current_timestamp()))
        df.write.mode("overwrite").parquet(paths.bronze(dataset))
        counts[dataset] = spark.read.parquet(paths.bronze(dataset)).count()
        print(f"bronze {dataset}: {counts[dataset]:,} rows -> {paths.bronze(dataset)}")
    return counts


def main(argv=None) -> int:
    p = add_common_args(argparse.ArgumentParser(description=__doc__))
    p.add_argument("--format", default="csv", choices=["csv", "json", "parquet"], help="format of the large raw datasets")
    a = p.parse_args(argv)
    spark = get_spark("greencompute-bronze-ingest", a.master)
    try:
        run(spark, Paths.default(a.base_uri), a.format)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
