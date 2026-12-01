"""Kafka message contracts and replay logic (pure Python - testable without a broker).

Topics
  energy-readings   key = facility_id   value = IT / cooling / other / total / renewable energy for one hour
  water-readings    key = facility_id   value = water litres for one hour
  weather-readings  key = city          value = temperature / humidity for one hour

Keying by facility_id means all readings of a facility go to the same partition (Kafka's default partitioner
hashes the key), so per-facility ordering is preserved and a consumer group can scale out by partition.
"""
from __future__ import annotations

import json
from typing import Iterator

import pandas as pd

SCHEMA_VERSION = "1"
TOPIC_ENERGY, TOPIC_WATER, TOPIC_WEATHER = "energy-readings", "water-readings", "weather-readings"
TOPICS = (TOPIC_ENERGY, TOPIC_WATER, TOPIC_WEATHER)
DEFAULT_PARTITIONS = 3


def _ts(value) -> str:
    return pd.Timestamp(value).strftime("%Y-%m-%d %H:%M:%S")


def _f(x):
    return None if x is None or (isinstance(x, float) and x != x) else float(x)


def energy_message(row) -> tuple[str, dict]:
    return row["facility_id"], {
        "schema_version": SCHEMA_VERSION, "facility_id": row["facility_id"], "event_ts": _ts(row["ts"]),
        "it_kwh": _f(row["it_kwh"]), "cooling_kwh": _f(row["cooling_kwh"]), "other_kwh": _f(row["other_kwh"]),
        "total_kwh": _f(row["total_kwh"]), "renewable_kwh": _f(row["renewable_kwh"])}


def water_message(row) -> tuple[str, dict]:
    return row["facility_id"], {"schema_version": SCHEMA_VERSION, "facility_id": row["facility_id"],
                                "event_ts": _ts(row["ts"]), "water_litres": _f(row["water_litres"])}


def weather_message(row) -> tuple[str, dict]:
    return row["city"], {"schema_version": SCHEMA_VERSION, "city": row["city"], "event_ts": _ts(row["ts"]),
                         "temperature_c": _f(row["temperature_c"]), "humidity_pct": _f(row["humidity_pct"])}


def encode(value: dict) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


def decode(raw: bytes) -> dict:
    return json.loads(raw.decode("utf-8"))


def replay(silver: pd.DataFrame, weather: pd.DataFrame | None = None, limit: int | None = None,
           start: str | None = None) -> Iterator[tuple[str, str, dict]]:
    """Yield (topic, key, value) in event-time order. Weather is emitted once per city-hour."""
    s = silver.sort_values(["ts", "facility_id"])
    if start:
        s = s[s["ts"] >= pd.Timestamp(start)]
    w = None
    if weather is not None:
        w = weather.copy()
        w["ts"] = pd.to_datetime(w["timestamp"], errors="coerce")
        w = w.dropna(subset=["ts"])
        w = w[w["city"].isin(s["city"].unique())]
        if start:
            w = w[w["ts"] >= pd.Timestamp(start)]
    emitted = 0
    weather_by_hour = {t: g for t, g in w.groupby("ts")} if w is not None else {}
    for ts, group in s.groupby("ts", sort=True):
        if ts in weather_by_hour:
            for row in weather_by_hour[ts].to_dict("records"):
                yield (TOPIC_WEATHER, *weather_message(row))
        for row in group.to_dict("records"):
            yield (TOPIC_ENERGY, *energy_message(row))
            yield (TOPIC_WATER, *water_message(row))
            emitted += 1
            if limit and emitted >= limit:
                return


class StreamingProcessor:
    """Consumer-side processing: per-facility hourly totals + the same same-hour z-score rule as the batch
    detector for total energy (energy_spike). State is in memory; offsets are committed by the caller."""

    def __init__(self, window: int = 7, min_periods: int = 5, z_threshold: float = 4.0, floor: float = 0.05):
        self.window, self.min_periods, self.z_threshold, self.floor = window, min_periods, z_threshold, floor
        self._history: dict = {}
        self.totals: dict = {}
        self.processed = 0

    def process(self, msg: dict) -> list[dict]:
        import statistics
        from collections import deque

        fid, ts, total = msg["facility_id"], pd.Timestamp(msg["event_ts"]), msg.get("total_kwh")
        self.processed += 1
        if total is None:
            return []
        hour_key = (fid, ts.strftime("%Y-%m-%d %H"))
        agg = self.totals.setdefault(fid, {"readings": 0, "total_kwh": 0.0, "it_kwh": 0.0})
        agg["readings"] += 1
        agg["total_kwh"] += total
        agg["it_kwh"] += msg.get("it_kwh") or 0.0
        hist = self._history.setdefault((fid, ts.hour), deque(maxlen=self.window))
        alerts = []
        if len(hist) >= self.min_periods:
            mean, std = statistics.fmean(hist), statistics.stdev(hist)
            eff = max(std, self.floor * abs(mean))
            z = (total - mean) / eff if eff > 0 else float("nan")
            if z >= self.z_threshold:
                alerts.append({"facility_id": fid, "event_ts": msg["event_ts"], "anomaly_type": "energy_spike",
                               "observed": total, "baseline_mean": mean, "zscore": z,
                               "explanation": f"total_kwh {total:.3f} is {z:.1f} std devs above the same-hour baseline {mean:.3f}"})
        hist.append(total)
        return alerts
