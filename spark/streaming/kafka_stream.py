"""OPTIONAL - Spark Structured Streaming: Kafka energy-readings -> hourly facility aggregates -> Parquet.

Demonstrates: Kafka source (key/value, partitions, offsets), JSON parsing, event-time windows with a
watermark, checkpointing (restart recovers offsets and state), and a file sink in append mode.

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 spark/streaming/kafka_stream.py \
        --bootstrap kafka:9092 --topic energy-readings --once

The Kafka connector is downloaded at submit time (needs internet from the Spark container).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import DoubleType, StringType, StructField, StructType  # noqa: E402

from common.config import layer_uri  # noqa: E402
from spark.common.paths import add_common_args  # noqa: E402
from spark.common.session import get_spark  # noqa: E402

ENERGY_SCHEMA = StructType([
    StructField("schema_version", StringType()), StructField("facility_id", StringType()),
    StructField("event_ts", StringType()), StructField("it_kwh", DoubleType()), StructField("cooling_kwh", DoubleType()),
    StructField("other_kwh", DoubleType()), StructField("total_kwh", DoubleType()), StructField("renewable_kwh", DoubleType())])


def build_stream(spark, bootstrap: str, topic: str, starting_offsets: str = "earliest"):
    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("subscribe", topic)
           .option("startingOffsets", starting_offsets).option("failOnDataLoss", "false").load())
    return (raw.select(F.col("key").cast("string").alias("kafka_key"), F.col("partition"), F.col("offset"),
                       F.from_json(F.col("value").cast("string"), ENERGY_SCHEMA).alias("m"))
            .select("kafka_key", "partition", "offset", "m.*")
            .withColumn("event_time", F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss"))
            .filter(F.col("event_time").isNotNull() & F.col("it_kwh").isNotNull() & (F.col("it_kwh") >= 0)))


def run(spark, bootstrap: str, topic: str, out: str, checkpoint: str, once: bool, trigger_seconds: int):
    s = build_stream(spark, bootstrap, topic)
    agg = (s.withWatermark("event_time", "2 hours").groupBy(F.window("event_time", "1 hour"), "facility_id")
           .agg(F.count("*").alias("readings"), F.sum("it_kwh").alias("it_kwh"), F.sum("total_kwh").alias("total_kwh"),
                F.sum("renewable_kwh").alias("renewable_kwh"))
           .select("facility_id", F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                   "readings", "it_kwh", "total_kwh", "renewable_kwh",
                   F.when(F.col("it_kwh") > 0, F.col("total_kwh") / F.col("it_kwh")).alias("pue")))
    writer = (agg.writeStream.outputMode("append").format("parquet").option("path", out)
              .option("checkpointLocation", checkpoint))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime=f"{trigger_seconds} seconds")
    q = writer.start()
    q.awaitTermination()


def main(argv=None) -> int:
    p = add_common_args(argparse.ArgumentParser(description=__doc__))
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topic", default="energy-readings")
    p.add_argument("--once", action="store_true", help="process everything currently in the topic, then stop")
    p.add_argument("--trigger-seconds", type=int, default=10)
    a = p.parse_args(argv)
    base = a.base_uri
    out = layer_uri("gold", "stream_energy_hourly", base)
    ckpt = layer_uri("checkpoints", "energy_hourly", base)
    spark = get_spark("greencompute-kafka-stream", a.master)
    try:
        run(spark, a.bootstrap, a.topic, out, ckpt, a.once, a.trigger_seconds)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
