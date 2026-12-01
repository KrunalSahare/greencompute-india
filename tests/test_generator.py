import json

import numpy as np
import pandas as pd
import pytest

from common.io import ParquetUnavailable, parquet_available, read_dataset
from ingestion.generators.generate import GenConfig, expected_rows, generate_dataset
from ingestion.generators.provenance import sha256_file
from pipeline.bronze import dataset_files
from tests.helpers import ROOT, dataset


def test_reference_volumes_match_the_brief():
    assert expected_rows(20, 5) == 876_000
    assert expected_rows(500, 5) == 21_900_000


def test_same_seed_is_byte_identical_and_different_seed_differs():
    a = dataset("repro_a", facilities=2, days=10, seed=1)
    b = dataset("repro_b", facilities=2, days=10, seed=1)
    c = dataset("repro_c", facilities=2, days=10, seed=2)
    f = lambda d: sha256_file(dataset_files(d, "energy_readings")[0])
    assert f(a) == f(b)
    assert f(a) != f(c)


def test_years_parameter_is_365_day_blocks_and_row_count_is_exact_without_anomalies():
    out = ROOT / "volume"
    generate_dataset(GenConfig(facilities=2, years=1, anomalies=False), out)
    rows = sum(len(read_dataset(f, raw=True)) for f in dataset_files(out, "energy_readings"))
    assert rows == expected_rows(2, 1) == 2 * 24 * 365


def test_anomalies_change_row_count_and_are_logged_in_ground_truth():
    d = dataset("anom", facilities=3, days=90, seed=9, anomaly_scale=4.0)
    gt = pd.read_csv(d / "anomaly_ground_truth.csv")
    rows = sum(len(read_dataset(f, raw=True)) for f in dataset_files(d, "energy_readings"))
    assert {"missing_reading", "duplicate_reading", "energy_spike"} <= set(gt["anomaly_type"])
    assert rows != 3 * 24 * 90
    assert set(gt["anomaly_type"]) <= {"energy_spike", "cooling_fault", "water_anomaly", "sensor_fault", "unit_error",
                                       "inconsistent_total", "missing_reading", "duplicate_reading", "invalid_timestamp"}


def test_no_anomalies_flag_produces_empty_ground_truth_and_valid_rows():
    d = dataset("clean", facilities=3, days=30, seed=3, anomalies=False)
    assert len(pd.read_csv(d / "anomaly_ground_truth.csv")) == 0
    df = pd.concat([pd.read_csv(f) for f in dataset_files(d, "energy_readings")])
    assert df.notna().all().all() and (df[["it_kwh", "cooling_kwh", "water_litres"]] > 0).all().all()


def test_csv_and_json_outputs_contain_identical_values():
    a = dataset("fmt", facilities=2, days=7, seed=4, fmt="csv")
    b = dataset("fmt", facilities=2, days=7, seed=4, fmt="json")
    ca = pd.concat([read_dataset(f, raw=True) for f in dataset_files(a, "energy_readings")]).reset_index(drop=True)
    cb = pd.concat([read_dataset(f, raw=True) for f in dataset_files(b, "energy_readings")]).reset_index(drop=True)
    assert len(ca) == len(cb)
    for col in ("it_kwh", "cooling_kwh", "total_kwh", "water_litres", "temperature_c"):
        x, y = pd.to_numeric(ca[col], errors="coerce"), pd.to_numeric(cb[col], errors="coerce")
        assert np.allclose(x.fillna(-1), y.fillna(-1))
    assert (ca["timestamp"].astype(str) == cb["timestamp"].astype(str)).all()


def test_parquet_output_works_or_fails_with_clear_message():
    if parquet_available():
        d = dataset("pq", facilities=2, days=5, seed=4, fmt="parquet")
        assert sum(len(read_dataset(f, raw=True)) for f in dataset_files(d, "energy_readings")) > 200
    else:
        with pytest.raises(ParquetUnavailable, match="pyarrow"):
            generate_dataset(GenConfig(facilities=1, days=2, output_format="parquet"), ROOT / "pq_fail")


def test_physical_relationships_hold_in_clean_data():
    d = dataset("phys", facilities=10, days=120, seed=21, anomalies=False)
    df = pd.concat([pd.read_csv(f) for f in dataset_files(d, "energy_readings")])
    fac = pd.read_csv(d / "facilities.csv")[["facility_id", "it_capacity_kw"]]
    df = df.merge(fac, on="facility_id")
    assert (df["it_kwh"] <= df["it_capacity_kw"]).all()
    assert (df["total_kwh"] > df["it_kwh"]).all()
    assert np.allclose(df["total_kwh"], df["it_kwh"] + df["cooling_kwh"] + df["other_kwh"], atol=0.001)
    assert (df["renewable_kwh"] <= df["total_kwh"] + 1e-6).all()
    df["pue"] = df["total_kwh"] / df["it_kwh"]
    df["wue"] = df["water_litres"] / df["it_kwh"]
    by = df.groupby("cooling_type")[["pue", "wue"]].median()
    present = set(by.index)
    if {"air_cooled_crac", "liquid_cooling"} <= present:
        assert by.loc["air_cooled_crac", "pue"] > by.loc["liquid_cooling", "pue"]
    if {"evaporative", "liquid_cooling"} <= present:
        assert by.loc["evaporative", "wue"] > by.loc["liquid_cooling", "wue"]
    cooled = df[df["cooling_type"] == "air_cooled_crac"]
    if len(cooled) > 500:
        r = cooled["cooling_kwh"] / cooled["it_kwh"]
        assert r.corr(cooled["temperature_c"]) > 0.4  # hotter -> more cooling per IT kWh


def test_it_load_has_a_daily_cycle():
    d = dataset("cycle", facilities=3, days=60, seed=8, anomalies=False)
    df = pd.concat([pd.read_csv(f) for f in dataset_files(d, "energy_readings")])
    df["hour"] = pd.to_datetime(df["timestamp"]).dt.hour
    by_hour = df.groupby("hour")["it_kwh"].mean()
    assert by_hour.idxmax() in range(17, 23)
    assert by_hour.max() / by_hour.min() > 1.05


def test_facilities_are_prefix_stable_across_dataset_sizes():
    small = pd.read_csv(dataset("prefix", facilities=3, days=3, seed=6) / "facilities.csv")
    large = pd.read_csv(dataset("prefix", facilities=5, days=3, seed=6) / "facilities.csv")
    assert small.equals(large.head(3))


def test_provenance_manifest_labels_every_dataset_and_names_are_fictional():
    d = dataset("prov", facilities=3, days=5, seed=2)
    m = json.loads((d / "data_provenance.json").read_text(encoding="utf-8"))
    assert "SYNTHETIC" in m["disclaimer"]
    classes = {k: v["data_source_class"] for k, v in m["datasets"].items()}
    assert classes["energy_readings"] == "simulated" and classes["tariffs"] == "estimated"
    assert classes["emission_factors"] == "estimated"
    assert all(v["rows"] > 0 for k, v in m["datasets"].items() if k != "anomaly_ground_truth")
    fac = pd.read_csv(d / "facilities.csv")
    assert fac["facility_name"].str.startswith("Synthetic Facility").all()
    assert (fac["data_source"] == "simulated").all()
    ef = pd.read_csv(d / "emission_factors.csv")
    assert (ef["verified"].astype(str).str.lower() == "false").all() and ef["source_url"].notna().all()


def test_unknown_city_and_bad_sizes_are_rejected():
    with pytest.raises(ValueError, match="Unknown cities"):
        generate_dataset(GenConfig(facilities=1, days=1, cities=("Atlantis",)), ROOT / "bad_city")
    with pytest.raises(ValueError):
        generate_dataset(GenConfig(facilities=0, days=1), ROOT / "bad_size")


def test_regenerating_into_the_same_directory_leaves_no_stale_files():
    """Regression: a 2-year run followed by a 1-year run (or csv then json) must not leave old files behind."""
    out = ROOT / "regen"
    generate_dataset(GenConfig(facilities=3, years=2, anomalies=False), out)
    assert len(dataset_files(out, "energy_readings")) >= 2
    generate_dataset(GenConfig(facilities=2, days=30, anomalies=False), out)
    files = dataset_files(out, "energy_readings")
    assert len(files) == 1 and len(pd.read_csv(files[0])) == 2 * 24 * 30
    assert len(pd.read_csv(out / "facilities.csv")) == 2
    generate_dataset(GenConfig(facilities=2, days=5, anomalies=False, output_format="json"), out)
    assert {f.suffix for f in dataset_files(out, "energy_readings")} == {".jsonl"}
    assert {f.suffix for f in dataset_files(out, "weather_hourly")} == {".jsonl"} and not (out / "weather_hourly.csv").exists()
