"""SparkSession factory. pyspark is imported lazily so this module can be imported without it."""
from __future__ import annotations

import os


def get_spark(app_name: str, master: str | None = None, conf: dict | None = None):
    """``master=None`` lets spark-submit (--master) decide; pass local[*] for tests."""
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    settings = {
        # Timestamps are naive wall-clock labels (IST). Use UTC so no DST/zone shifting can occur.
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.ansi.enabled": "false",          # invalid casts / timestamps become NULL (the contract)
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.shuffle.partitions": os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"),
        "spark.sql.parquet.compression.codec": "snappy",
        "spark.sql.sources.partitionOverwriteMode": "static",  # full-refresh, idempotent overwrite
    }
    settings.update(conf or {})
    for key, value in settings.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark
