"""Data-quality reporting and post-processing quality checks on Gold outputs."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from common.io import read_dataset


class QualityCheckFailed(RuntimeError):
    pass


def completeness_report(silver: pd.DataFrame) -> pd.DataFrame:
    g = silver.groupby("facility_id")["ts"].agg(["min", "max", "count"]).reset_index()
    g["expected_hours"] = ((g["max"] - g["min"]).dt.total_seconds() // 3600 + 1).astype(int)
    g["missing_hours"] = g["expected_hours"] - g["count"]
    g["completeness_pct"] = g["count"] / g["expected_hours"] * 100.0
    return g.rename(columns={"min": "first_ts", "max": "last_ts", "count": "present_hours"})


def _check(name: str, ok: bool, detail: str = "", severity: str = "error") -> dict:
    return {"name": name, "status": "pass" if ok else ("fail" if severity == "error" else "warn"), "detail": detail}


def run_quality_checks(gold_dir: Path, min_completeness_pct: float = 90.0) -> list[dict]:
    """Verify the Gold layer is internally consistent. Works for pandas- and Spark-produced outputs."""
    gold_dir = Path(gold_dir)
    checks: list[dict] = []
    tables = {}
    for name in ("gold_daily_facility", "gold_monthly_facility", "gold_hourly_profile", "gold_anomalies"):
        try:
            tables[name] = read_dataset(gold_dir / name)
            if name == "gold_anomalies":  # clean data legitimately has no anomalies: the table must exist, not be non-empty
                checks.append(_check("gold_anomalies exists (may be empty)", True, f"{len(tables[name]):,} rows"))
            else:
                checks.append(_check(f"{name} exists and is non-empty", len(tables[name]) > 0, f"{len(tables[name]):,} rows"))
        except FileNotFoundError:
            label = "gold_anomalies exists (may be empty)" if name == "gold_anomalies" else f"{name} exists and is non-empty"
            checks.append(_check(label, False, "missing"))
    daily, monthly = tables.get("gold_daily_facility"), tables.get("gold_monthly_facility")
    if daily is not None and len(daily):
        sums = ["it_kwh", "cooling_kwh", "other_kwh", "total_kwh", "water_litres", "renewable_kwh", "cost_inr", "co2e_kg"]
        neg = {c: int((daily[c] < 0).sum()) for c in sums if (daily[c] < 0).any()}
        checks.append(_check("no negative energy/water/cost/emissions", not neg, str(neg)))
        checks.append(_check("daily keys unique (facility_id, reading_date)",
                             not daily.duplicated(["facility_id", "reading_date"]).any()))
        checks.append(_check("hours per day <= 24", int(daily["hours"].max()) <= 24, f"max={daily['hours'].max()}"))
        valid = daily["it_kwh"] > 0
        checks.append(_check("PUE >= 1 wherever IT energy > 0", bool((daily.loc[valid, "pue"] >= 1 - 1e-9).all()),
                             f"min={daily.loc[valid, 'pue'].min():.4f}"))
        recomputed = daily.loc[valid, "total_kwh"] / daily.loc[valid, "it_kwh"]
        checks.append(_check("PUE equals total/IT (ratios derived from sums)",
                             bool(np.allclose(recomputed, daily.loc[valid, "pue"], rtol=1e-6))))
        checks.append(_check("renewable <= total energy", bool((daily["renewable_kwh"] <= daily["total_kwh"] * (1 + 1e-9)).all())))
        checks.append(_check("net CO2e <= gross CO2e", bool((daily["co2e_kg"] <= daily["co2e_gross_kg"] * (1 + 1e-9) + 1e-9).all())))
        comp = float(daily["completeness_pct"].mean())
        checks.append(_check(f"mean daily completeness >= {min_completeness_pct:.0f}%", comp >= min_completeness_pct,
                             f"{comp:.2f}%", severity="warn"))
    if daily is not None and monthly is not None and len(daily) and len(monthly):
        d = daily.groupby(["facility_id", "year", "month"], as_index=False)[["total_kwh", "water_litres", "co2e_kg"]].sum()
        m = monthly[["facility_id", "year", "month", "total_kwh", "water_litres", "co2e_kg"]]
        j = d.merge(m, on=["facility_id", "year", "month"], suffixes=("_d", "_m"), how="outer")
        ok = bool(j.notna().all().all()) and all(
            np.allclose(j[f"{c}_d"], j[f"{c}_m"], rtol=1e-9, atol=1e-6) for c in ("total_kwh", "water_litres", "co2e_kg"))
        checks.append(_check("monthly totals reconcile with daily totals", ok, f"{len(j):,} facility-months compared"))
    return checks


def assert_quality(checks: list[dict]) -> None:
    failed = [c for c in checks if c["status"] == "fail"]
    if failed:
        raise QualityCheckFailed("; ".join(f"{c['name']} ({c['detail']})" for c in failed))


def main(argv=None) -> int:
    import argparse
    import json

    from common import config

    ap = argparse.ArgumentParser(description="Run quality checks on a Gold directory (pandas- or Spark-produced)")
    ap.add_argument("--gold", default=str(config.GOLD_DIR))
    a = ap.parse_args(argv)
    checks = run_quality_checks(Path(a.gold))
    for c in checks:
        print(f"{c['status'].upper():5} {c['name']}  {c['detail']}")
    print(json.dumps({s: sum(1 for c in checks if c["status"] == s) for s in ("pass", "warn", "fail")}))
    return 1 if any(c["status"] == "fail" for c in checks) else 0


if __name__ == "__main__":
    import sys

    sys.exit(main())
