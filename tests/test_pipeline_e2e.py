import json
import shutil

import pandas as pd
import pytest

from common.io import read_dataset
from pipeline.bronze import RawValidationError, dataset_files, land_bronze, validate_raw
from pipeline.quality import QualityCheckFailed, assert_quality, run_quality_checks
from pipeline.run_local import run_pipeline
from tests.helpers import ROOT, dataset

KW = dict(facilities=3, days=60, seed=5, anomalies=True, anomaly_scale=3.0)


def run(tag, src=None, fmt="csv"):
    data_dir = ROOT / f"data_{tag}"
    rep = run_pipeline(src or dataset("tiny", **KW), "t", data_dir, fmt)
    return data_dir, rep


def test_end_to_end_creates_all_layers_and_passes_quality_checks():
    data_dir, rep = run("e2e")
    for p in ("raw/t/_manifest.json", "processed/silver/silver_readings", "processed/silver/silver_rejects",
              "processed/gold/gold_daily_facility", "processed/gold/gold_monthly_facility", "processed/gold/gold_hourly_profile",
              "processed/gold/gold_daily_weather", "processed/gold/gold_anomalies", "processed/gold/dim_facilities",
              "processed/gold/_catalog.json", "processed/dq/dq_report.json"):
        assert (data_dir / p).exists(), p
    assert all(c["status"] != "fail" for c in rep["quality_checks"])
    assert rep["cleaning"]["rows_out"] + rep["cleaning"]["rows_rejected"] + rep["cleaning"]["duplicates_removed"] == rep["cleaning"]["rows_in"]
    catalog = json.loads((data_dir / "processed/gold/_catalog.json").read_text(encoding="utf-8"))
    assert "SYNTHETIC" in catalog["data_classification"]


def test_gold_totals_equal_silver_totals():
    data_dir, _ = run("totals")
    silver = read_dataset(data_dir / "processed/silver/silver_readings")
    daily = read_dataset(data_dir / "processed/gold/gold_daily_facility")
    monthly = read_dataset(data_dir / "processed/gold/gold_monthly_facility")
    for col in ("it_kwh", "total_kwh", "water_litres", "co2e_kg", "cost_inr"):
        assert daily[col].sum() == pytest.approx(silver[col].sum())
        assert monthly[col].sum() == pytest.approx(silver[col].sum())
    assert set(silver["year"]) == {2023} and set(silver["month"]) == {1, 2, 3}


def test_pipeline_is_idempotent():
    data_dir, first = run("idem")
    gold = {t: read_dataset(data_dir / "processed/gold" / t).sort_values(
        ["facility_id", "reading_date"] if "reading_date" in read_dataset(data_dir / "processed/gold" / t).columns else None
    ).reset_index(drop=True) if t.startswith("gold_daily_f") else read_dataset(data_dir / "processed/gold" / t)
        for t in ("gold_daily_facility", "gold_monthly_facility", "gold_anomalies")}
    second = run_pipeline(dataset("tiny", **KW), "t", data_dir, "csv")
    assert second["landing"]["ingested"] == 0 and second["landing"]["unchanged"] > 0
    for t, before in gold.items():
        after = read_dataset(data_dir / "processed/gold" / t)
        if t.startswith("gold_daily_f"):
            after = after.sort_values(["facility_id", "reading_date"]).reset_index(drop=True)
        pd.testing.assert_frame_equal(before, after)
    assert first["cleaning"] == second["cleaning"]


def test_changed_input_is_reingested_and_outputs_follow():
    src = ROOT / "mutable_src"
    shutil.copytree(dataset("tiny", **KW), src)
    data_dir, a = run("change", src)
    f = dataset_files(src, "energy_readings")[0]
    f.write_text(f.read_text(encoding="utf-8").replace("DC-MUM-001", "DC-MUM-001", 1)
                 + "DC-MUM-001,2023-03-01 00:00:00,Mumbai,Maharashtra,1,1,1,3,1,0,25,60,chilled_water,8,simulated\n",
                 encoding="utf-8")
    b = run_pipeline(src, "t", data_dir, "csv")
    assert b["landing"]["ingested"] >= 1
    assert b["cleaning"]["rows_in"] == a["cleaning"]["rows_in"] + 1


def test_csv_and_json_inputs_give_identical_gold_results():
    a_dir, _ = run("fmt_csv", dataset("tiny", **{**KW, "fmt": "csv"}))
    b_dir, _ = run("fmt_json", dataset("tiny", **{**KW, "fmt": "json"}))
    for t in ("gold_daily_facility", "gold_monthly_facility", "gold_anomalies"):
        x, y = read_dataset(a_dir / "processed/gold" / t), read_dataset(b_dir / "processed/gold" / t)
        key = ["facility_id", "reading_date"] if "reading_date" in x.columns else list(x.columns[:4])
        x, y = x.sort_values(key).reset_index(drop=True), y.sort_values(key).reset_index(drop=True)
        pd.testing.assert_frame_equal(x, y, check_exact=False, rtol=1e-9)


def test_raw_validation_rejects_missing_dataset_and_missing_columns():
    bad = ROOT / "bad_raw"
    shutil.copytree(dataset("tiny", **KW), bad)
    (bad / "tariffs.csv").unlink()
    f = dataset_files(bad, "energy_readings")[0]
    df = pd.read_csv(f).drop(columns=["it_kwh"])
    df.to_csv(f, index=False)
    rep = validate_raw(bad)
    assert not rep["ok"]
    assert any("tariffs" in e for e in rep["errors"]) and any("missing columns" in e and "it_kwh" in e for e in rep["errors"])
    with pytest.raises(RawValidationError):
        run_pipeline(bad, "bad", ROOT / "data_bad", "csv")


def test_landing_zone_manifest_records_checksums_and_row_counts():
    src, raw = dataset("tiny", **KW), ROOT / "landing_check"
    res = land_bronze(src, raw)
    mani = json.loads((raw / "_manifest.json").read_text(encoding="utf-8"))
    assert res["ingested"] == len(mani["files"])
    rd = mani["files"]["energy_readings/energy_readings_2023.csv"]
    assert rd["rows"] == len(pd.read_csv(src / "energy_readings/energy_readings_2023.csv")) and len(rd["sha256"]) == 64
    assert not any("ground_truth" in k for k in mani["files"])  # evaluation labels are never landed


def test_quality_checks_detect_corrupted_gold_tables():
    data_dir, _ = run("qc")
    gold = data_dir / "processed/gold"
    assert all(c["status"] != "fail" for c in run_quality_checks(gold))
    p = next((gold / "gold_daily_facility").rglob("part-*.csv"))
    df = pd.read_csv(p)
    df.loc[0, "pue"] = 0.5
    df.loc[1, "total_kwh"] = df.loc[1, "total_kwh"] * 2
    df.to_csv(p, index=False)
    checks = run_quality_checks(gold)
    failed = {c["name"] for c in checks if c["status"] == "fail"}
    assert "PUE >= 1 wherever IT energy > 0" in failed and "monthly totals reconcile with daily totals" in failed
    with pytest.raises(QualityCheckFailed):
        assert_quality(checks)


def test_landing_zone_prunes_stale_files_so_reruns_never_process_old_data():
    """Regression: a shrinking source must not leave its previous files in the landing zone."""
    big = dataset("stale_big", facilities=3, days=500, seed=5, anomalies=False)          # spans 2023 and 2024 -> 2 readings files
    small = dataset("stale_small", facilities=3, days=40, seed=5, anomalies=False)       # one file
    data_dir = ROOT / "data_stale"
    first = run_pipeline(big, "s", data_dir, "csv")
    assert len(list((data_dir / "raw/s/energy_readings").glob("*.csv"))) == 2
    second = run_pipeline(small, "s", data_dir, "csv")
    assert len(list((data_dir / "raw/s/energy_readings").glob("*.csv"))) == 1
    assert len(second["landing"]["pruned"]) == 1 and second["cleaning"]["rows_in"] < first["cleaning"]["rows_in"] / 5
    assert second["cleaning"]["rows_in"] == 3 * 24 * 40


def test_mixed_formats_in_one_dataset_are_rejected_by_validation():
    src = ROOT / "mixed_fmt"
    shutil.copytree(dataset("tiny", **KW), src)
    shutil.copy2(src / "weather_hourly.csv", src / "weather_hourly.jsonl")
    rep = validate_raw(src)
    assert not rep["ok"] and any("mixed file formats" in e for e in rep["errors"])


def test_clean_data_with_no_anomalies_is_not_a_quality_failure():
    clean = dataset("clean_ok", facilities=2, days=40, seed=3, anomalies=False)
    rep = run_pipeline(clean, "c", ROOT / "data_clean_ok", "csv")
    assert rep["anomalies"]["total"] == 0 and rep["cleaning"]["rows_rejected"] == 0   # clean input: nothing flagged, nothing rejected
    assert all(c["status"] != "fail" for c in rep["quality_checks"])


def test_malformed_input_file_is_reported_as_a_validation_error_not_a_crash():
    src = ROOT / "garbled"
    shutil.copytree(dataset("tiny", **KW), src)
    (src / "weather_hourly.csv").unlink()
    (src / "weather_hourly.jsonl").write_text("this is not json\n", encoding="utf-8")
    rep = validate_raw(src)
    assert not rep["ok"] and any("cannot read header" in e for e in rep["errors"])
