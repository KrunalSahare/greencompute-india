"""Kafka module: message contracts, replay ordering and the streaming spike rule (pure logic).
Broker interaction (topics, producer, consumer groups, offsets, Spark Structured Streaming) is NOT tested here."""
import json

import numpy as np
import pandas as pd
import pytest

from analytics.anomaly_detection import AnomalyParams, detect_anomalies
from ingestion.kafka import messages as km
from ingestion.kafka.producer import main as producer_main
from tests.helpers import dataset, load_raw, silver

KW = dict(facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0)


def sample_silver():
    return silver("tiny", **KW).silver


def test_message_contracts_keys_and_json_roundtrip():
    row = sample_silver().iloc[0].to_dict()
    key, val = km.energy_message(row)
    assert key == row["facility_id"] and val["facility_id"] == key and val["schema_version"] == "1"
    assert set(val) == {"schema_version", "facility_id", "event_ts", "it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "renewable_kwh"}
    assert km.decode(km.encode(val)) == val
    wkey, wval = km.water_message(row)
    assert wkey == key and wval["water_litres"] == pytest.approx(row["water_litres"])
    ckey, cval = km.weather_message({"city": "Mumbai", "ts": "2023-01-01 05:00:00", "temperature_c": "27.5", "humidity_pct": float("nan")})
    assert ckey == "Mumbai" and cval["humidity_pct"] is None and cval["event_ts"] == "2023-01-01 05:00:00"


def test_replay_is_time_ordered_and_emits_energy_and_water_per_reading():
    s = sample_silver()
    msgs = list(km.replay(s, limit=300))
    energy = [m for m in msgs if m[0] == km.TOPIC_ENERGY]
    water = [m for m in msgs if m[0] == km.TOPIC_WATER]
    assert len(energy) == len(water) == 300
    ts = [m[2]["event_ts"] for m in energy]
    assert ts == sorted(ts)
    assert {m[0] for m in msgs} <= set(km.TOPICS)


def test_replay_with_weather_publishes_each_city_hour_once():
    d = dataset("tiny", **KW)
    weather = load_raw(d)["weather_hourly"]
    msgs = list(km.replay(sample_silver(), weather, limit=200))
    wx = [(m[1], m[2]["event_ts"]) for m in msgs if m[0] == km.TOPIC_WEATHER]
    assert wx and len(wx) == len(set(wx))


def test_same_key_always_maps_to_one_topic_key_so_partitioning_preserves_facility_order():
    msgs = [m for m in km.replay(sample_silver(), limit=500) if m[0] == km.TOPIC_ENERGY]
    by_key = {}
    for _, k, v in msgs:
        by_key.setdefault(k, []).append(v["event_ts"])
    assert len(by_key) == 3 and all(v == sorted(v) for v in by_key.values())


def test_streaming_rule_flags_the_same_spike_hours_as_the_batch_detector():
    s = sample_silver().sort_values("ts")
    proc = km.StreamingProcessor()
    stream_hits = set()
    for topic, key, v in km.replay(s):
        if topic == km.TOPIC_ENERGY:
            for a in proc.process(v):
                stream_hits.add((a["facility_id"], a["event_ts"]))
    batch = detect_anomalies(s, AnomalyParams(min_periods=5))
    batch_hits = set(map(tuple, batch.loc[batch["anomaly_type"] == "energy_spike", ["facility_id", "event_ts"]].to_numpy()))
    assert len(batch_hits) > 0
    assert stream_hits == batch_hits


def test_processor_ignores_null_totals_and_tracks_per_facility_totals():
    p = km.StreamingProcessor()
    assert p.process({"facility_id": "A", "event_ts": "2023-01-01 00:00:00", "total_kwh": None}) == []
    p.process({"facility_id": "A", "event_ts": "2023-01-01 01:00:00", "total_kwh": 10.0, "it_kwh": 8.0})
    assert p.totals["A"]["total_kwh"] == 10.0 and p.processed == 2


def test_producer_dry_run_prints_json_messages_without_a_broker():
    import io, contextlib
    buf = io.StringIO()
    d = dataset("tiny", **KW)
    from pipeline.run_local import run_pipeline
    from tests.helpers import ROOT
    run_pipeline(d, "k", ROOT / "data_kafka", "csv")
    with contextlib.redirect_stdout(buf):
        producer_main(["--silver", str(ROOT / "data_kafka/processed/silver/silver_readings"), "--dry-run", "--limit", "3"])
    lines = [json.loads(l) for l in buf.getvalue().splitlines() if l.startswith("{")]
    assert len(lines) == 6 and {l["topic"] for l in lines} == {"energy-readings", "water-readings"}
