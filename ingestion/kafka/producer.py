"""Replay cleaned facility readings into Kafka as if sensors were publishing them.

    python -m ingestion.kafka.producer --silver data/processed/silver/silver_readings --limit 5000 --speed 0
    python -m ingestion.kafka.producer --dry-run --limit 5          # prints messages, needs no broker

--speed N : N simulated hours per wall-clock second (0 = as fast as possible).
This is a REPLAY of SYNTHETIC batch data. It is not live telemetry and the dashboard never claims otherwise.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd

from common import config
from common.io import read_dataset
from common.logging_setup import configure_logging, get_logger
from .messages import decode, encode, replay

log = get_logger("kafka.producer")


def main(argv=None) -> int:
    configure_logging()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default=config.KAFKA_BOOTSTRAP)
    ap.add_argument("--silver", default=str(config.SILVER_DIR / "silver_readings"))
    ap.add_argument("--weather", default=str(config.GOLD_DIR / "gold_daily_weather"), help="unused unless --weather-hourly given")
    ap.add_argument("--weather-hourly", default=None, help="optional weather_hourly file to publish to weather-readings")
    ap.add_argument("--limit", type=int, default=2000, help="number of facility-hours to publish")
    ap.add_argument("--start", default=None)
    ap.add_argument("--speed", type=float, default=0.0)
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)

    silver = read_dataset(Path(a.silver))
    weather = read_dataset(Path(a.weather_hourly), raw=True) if a.weather_hourly else None
    producer = None
    if not a.dry_run:
        from kafka import KafkaProducer  # type: ignore

        producer = KafkaProducer(bootstrap_servers=a.bootstrap, acks="all", retries=5, linger_ms=20,
                                 key_serializer=lambda k: k.encode("utf-8"), value_serializer=encode)
    sent, last_ts = 0, None
    t0 = time.time()
    for topic, key, value in replay(silver, weather, limit=a.limit, start=a.start):
        if a.speed > 0 and topic == "energy-readings":
            ts = pd.Timestamp(value["event_ts"])
            if last_ts is not None and ts > last_ts:
                time.sleep((ts - last_ts).total_seconds() / 3600.0 / a.speed)
            last_ts = ts
        if a.dry_run:
            print(json.dumps({"topic": topic, "key": key, "value": value}))
        else:
            producer.send(topic, key=key, value=value)
        sent += 1
    if producer:
        producer.flush()
        producer.close()
    log.info("published %d messages in %.1fs", sent, time.time() - t0)
    return 0


if __name__ == "__main__":
    sys.exit(main())
