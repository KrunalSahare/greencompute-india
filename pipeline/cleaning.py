"""Silver layer (pandas engine): parse, validate, repair, enrich.

Rule summary (thresholds in common/dq_rules.py; the Spark job spark/transformations/silver_clean.py
implements the SAME rules and flag order):

  1. timestamp must match YYYY-MM-DD HH:MM:SS and lie in [2000, 2100)      -> else REJECT invalid_timestamp
  2. duplicate (facility_id, timestamp)                                     -> keep first, count
  3. facility must exist in facilities metadata                             -> else REJECT unknown_facility
  4. unit validation: IT energy impossible for the facility's capacity but plausible /1000
     -> all four energy columns divided by 1000                             -> flag unit_corrected
  5. invalid values (missing, negative, above physical limit) become NaN    -> flag invalid_<field>
  6. energy reconciliation: one missing component is derived from the total; a missing or
     inconsistent total is recomputed from the components                   -> flags *_derived / total_*
     two or more missing components, or a negative derived value           -> REJECT unrecoverable_energy
  7. invalid water -> facility mean L/kWh (cooling-type default if none)    -> flag water_imputed
  8. invalid temperature/humidity -> city weather at the same hour          -> flag weather_imputed
  9. renewable: missing/negative -> 0 (conservative), above total -> total  -> renewable_assumed_zero / renewable_clipped
 10. tariff missing/<=0 -> base tariff for (state, year)                    -> flag tariff_filled
 11. enrichment: grid emission factor, cost, gross and net CO2e
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from analytics import metrics
from common.dq_rules import DEFAULT_RULES, DQRules
from common.schema import (ENERGY_COLUMNS, READING_COLUMNS, READING_NUMERIC_COLUMNS, SILVER_READINGS,
                           TIMESTAMP_FORMAT)

SILVER_COLUMNS = SILVER_READINGS.column_names + SILVER_READINGS.partition_names


@dataclass
class CleaningResult:
    silver: pd.DataFrame
    rejects: pd.DataFrame
    stats: dict


def parse_timestamp(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s.astype("string"), format=TIMESTAMP_FORMAT, errors="coerce")


def _num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce").astype(float)


def _unique(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    return df.drop_duplicates(subset=keys, keep="first")


def clean_readings(raw: pd.DataFrame, facilities: pd.DataFrame, weather: pd.DataFrame, tariffs: pd.DataFrame,
                   emission_factors: pd.DataFrame, cooling_systems: pd.DataFrame,
                   rules: DQRules = DEFAULT_RULES) -> CleaningResult:
    missing = [c for c in READING_COLUMNS if c not in raw.columns]
    if missing:
        raise ValueError(f"raw readings are missing required columns: {missing}")
    raw = raw[READING_COLUMNS].reset_index(drop=True)
    df = raw.copy()
    df["_row"] = np.arange(len(df))
    stats: dict = {"rows_in": int(len(df)), "rejects": {}, "flags": {}}
    reject_parts: list[pd.DataFrame] = []

    def reject(mask, reason: str) -> None:
        mask = np.asarray(mask, dtype=bool)
        if mask.any():
            part = raw.iloc[df.loc[mask, "_row"].to_numpy()].copy()
            part["reject_reason"] = reason
            reject_parts.append(part)
        stats["rejects"][reason] = stats["rejects"].get(reason, 0) + int(mask.sum())

    # 1. timestamps -----------------------------------------------------------
    df["ts"] = parse_timestamp(df["timestamp"])
    bad_ts = (df["ts"].isna() | (df["ts"] < pd.Timestamp(rules.min_ts)) | (df["ts"] >= pd.Timestamp(rules.max_ts))).to_numpy()
    reject(bad_ts, "invalid_timestamp")
    df = df.loc[~bad_ts].reset_index(drop=True)
    for c in READING_NUMERIC_COLUMNS:
        df[c] = _num(df[c])

    # 2. duplicates -----------------------------------------------------------
    dup = df.duplicated(subset=["facility_id", "ts"], keep="first")
    stats["duplicates_removed"] = int(dup.sum())
    df = df.loc[~dup].reset_index(drop=True)

    # 3. facility metadata (authoritative for city/state/cooling type/capacity) ----------------
    fac = _unique(facilities, ["facility_id"])[["facility_id", "it_capacity_kw", "city", "state", "cooling_type"]].copy()
    fac["it_capacity_kw"] = _num(fac["it_capacity_kw"])
    fac = fac.rename(columns={"city": "f_city", "state": "f_state", "cooling_type": "f_cooling"})
    df = df.merge(fac, on="facility_id", how="left")
    unknown = df["it_capacity_kw"].isna().to_numpy()
    reject(unknown, "unknown_facility")
    df = df.loc[~unknown].reset_index(drop=True)
    df["city"], df["state"], df["cooling_type"] = df["f_city"], df["f_state"], df["f_cooling"]
    cap = df["it_capacity_kw"].to_numpy()

    # 4. unit validation -------------------------------------------------------
    it0 = df["it_kwh"].to_numpy()
    unit_err = (it0 > rules.it_max_x_cap * cap) & (it0 / rules.unit_factor <= rules.it_max_x_cap * cap)
    for c in ENERGY_COLUMNS:
        df[c] = np.where(unit_err, df[c] / rules.unit_factor, df[c])

    # 5. invalid values --------------------------------------------------------
    def bad(col: str, hi) -> np.ndarray:
        v = df[col]
        return (v.isna() | (v < 0) | (v > hi)).to_numpy()

    inv = {
        "it": bad("it_kwh", rules.it_max_x_cap * cap),
        "cooling": bad("cooling_kwh", rules.cooling_max_x_cap * cap),
        "other": bad("other_kwh", rules.other_max_x_cap * cap),
        "total": bad("total_kwh", rules.total_max_x_cap * cap),
        "water": bad("water_litres", rules.water_max_per_kw * cap),
        "temperature": (df["temperature_c"].isna() | (df["temperature_c"] < rules.temperature_range[0])
                        | (df["temperature_c"] > rules.temperature_range[1])).to_numpy(),
        "humidity": (df["humidity_pct"].isna() | (df["humidity_pct"] < rules.humidity_range[0])
                     | (df["humidity_pct"] > rules.humidity_range[1])).to_numpy(),
    }
    it, cool, oth, tot = (np.where(inv[k], np.nan, df[c].to_numpy())
                          for k, c in (("it", "it_kwh"), ("cooling", "cooling_kwh"), ("other", "other_kwh"),
                                       ("total", "total_kwh")))

    # 6. energy reconciliation ------------------------------------------------
    n_null = inv["it"].astype(int) + inv["cooling"].astype(int) + inv["other"].astype(int)
    ssum = it + cool + oth
    tol = np.maximum(rules.total_tol_abs, rules.total_tol_pct * ssum)
    case0, case1 = n_null == 0, (n_null == 1) & ~inv["total"]
    total_derived = case0 & inv["total"]
    with np.errstate(invalid="ignore"):
        total_reconciled = case0 & ~inv["total"] & (np.abs(tot - ssum) > tol)
    it_d, cool_d, oth_d = case1 & inv["it"], case1 & inv["cooling"], case1 & inv["other"]
    new_it = np.where(it_d, tot - cool - oth, it)
    new_cool = np.where(cool_d, tot - it - oth, cool)
    new_oth = np.where(oth_d, tot - it - cool, oth)
    new_tot = np.where(total_derived | total_reconciled, ssum, tot)
    with np.errstate(invalid="ignore"):
        negative_derived = (it_d & (new_it < 0)) | (cool_d & (new_cool < 0)) | (oth_d & (new_oth < 0))
    unrecoverable = ~(case0 | case1) | negative_derived
    df["it_kwh"], df["cooling_kwh"], df["other_kwh"], df["total_kwh"] = new_it, new_cool, new_oth, new_tot
    flags = {
        "unit_corrected": unit_err, "invalid_it": inv["it"], "invalid_cooling": inv["cooling"],
        "invalid_other": inv["other"], "invalid_total": inv["total"], "invalid_water": inv["water"],
        "invalid_temperature": inv["temperature"], "invalid_humidity": inv["humidity"],
        "it_derived": it_d, "cooling_derived": cool_d, "other_derived": oth_d,
        "total_derived": total_derived, "total_reconciled": total_reconciled,
    }
    reject(unrecoverable, "unrecoverable_energy")
    keep = ~unrecoverable
    df = df.loc[keep].reset_index(drop=True)
    flags = {k: v[keep] for k, v in flags.items()}
    inv_water, inv_temp, inv_hum = inv["water"][keep], inv["temperature"][keep], inv["humidity"][keep]

    # 7. water imputation -------------------------------------------------------
    water = np.where(inv_water, np.nan, df["water_litres"].to_numpy())
    tmp = pd.DataFrame({"facility_id": df["facility_id"], "w": water, "i": np.where(inv_water, np.nan, df["it_kwh"])})
    agg = tmp.groupby("facility_id").agg(w=("w", "sum"), i=("i", "sum"))
    fac_ratio = (agg["w"] / agg["i"].where(agg["i"] > 0)).reindex(df["facility_id"]).to_numpy()
    default_ratio = df["cooling_type"].map(dict(zip(cooling_systems["cooling_type"], _num(cooling_systems["water_l_per_it_kwh"])))).astype(float).to_numpy()
    ratio = np.where(np.isnan(fac_ratio), default_ratio, fac_ratio)
    df["water_litres"] = np.where(inv_water, df["it_kwh"].to_numpy() * ratio, water)
    flags["water_imputed"] = inv_water

    # 8. weather imputation -------------------------------------------------------
    w = _unique(weather.assign(ts=parse_timestamp(weather["timestamp"])).dropna(subset=["ts"]), ["city", "ts"])
    w = w[["city", "ts", "temperature_c", "humidity_pct"]].copy()
    w["temperature_c"], w["humidity_pct"] = _num(w["temperature_c"]), _num(w["humidity_pct"])
    df = df.merge(w.rename(columns={"temperature_c": "w_temp", "humidity_pct": "w_hum"}), on=["city", "ts"], how="left")
    w_temp, w_hum = df["w_temp"].to_numpy(), df["w_hum"].to_numpy()
    df["temperature_c"] = np.where(inv_temp, w_temp, df["temperature_c"].to_numpy())
    df["humidity_pct"] = np.where(inv_hum, w_hum, df["humidity_pct"].to_numpy())
    flags["weather_imputed"] = (inv_temp & ~np.isnan(w_temp)) | (inv_hum & ~np.isnan(w_hum))

    # 9. renewable ---------------------------------------------------------------
    ren = df["renewable_kwh"].to_numpy()
    tot = df["total_kwh"].to_numpy()
    ren_missing = np.isnan(ren) | (ren < 0)
    with np.errstate(invalid="ignore"):
        ren_clipped = ~ren_missing & (ren > tot + 1e-9)
    df["renewable_kwh"] = np.where(ren_missing, 0.0, np.where(ren_clipped, tot, ren))
    flags["renewable_assumed_zero"], flags["renewable_clipped"] = ren_missing, ren_clipped

    # 10. tariff -----------------------------------------------------------------
    df["year"] = df["ts"].dt.year.astype(int)
    df["month"] = df["ts"].dt.month.astype(int)
    t = _unique(tariffs, ["state", "year"])[["state", "year", "tariff_inr_per_kwh"]].copy()
    t["year"], t["tariff_inr_per_kwh"] = _num(t["year"]).astype(int), _num(t["tariff_inr_per_kwh"])
    df = df.merge(t.rename(columns={"tariff_inr_per_kwh": "t_base"}), on=["state", "year"], how="left")
    tariff = df["tariff_inr_per_kwh"].to_numpy()
    tariff_bad = np.isnan(tariff) | (tariff <= 0)
    df["tariff_inr_per_kwh"] = np.where(tariff_bad, df["t_base"].to_numpy(), tariff)
    flags["tariff_filled"] = tariff_bad

    # 11. enrichment ---------------------------------------------------------------
    ef = emission_factors.copy()
    ef["year"] = _num(ef["year"]).astype(int)
    ef["ef"] = [float(metrics.emission_factor_to_kg_per_kwh(float(v), u))
                for v, u in zip(_num(ef["ef_kgco2e_per_kwh"]), ef["unit"])]
    state_ef = _unique(ef, ["geography", "year"])[["geography", "year", "ef"]].rename(columns={"geography": "state", "ef": "ef_state"})
    india_ef = _unique(ef[ef["geography"] == "India"], ["year"])[["year", "ef"]].rename(columns={"ef": "ef_india"})
    df = df.merge(state_ef, on=["state", "year"], how="left").merge(india_ef, on="year", how="left")
    df["ef_kgco2e_per_kwh"] = df["ef_state"].fillna(df["ef_india"])
    df["cost_inr"] = metrics.electricity_cost_inr(df["total_kwh"], df["tariff_inr_per_kwh"].fillna(0.0)).where(df["tariff_inr_per_kwh"].notna())
    df["co2e_gross_kg"] = metrics.emissions_kg(df["total_kwh"], df["ef_kgco2e_per_kwh"].fillna(0.0)).where(df["ef_kgco2e_per_kwh"].notna())
    df["co2e_kg"] = metrics.net_emissions_kg(df["total_kwh"], df["renewable_kwh"], df["ef_kgco2e_per_kwh"].fillna(0.0)).where(df["ef_kgco2e_per_kwh"].notna())

    # flags string -----------------------------------------------------------------
    order = rules.flag_order
    matrix = np.column_stack([np.asarray(flags[k], dtype=bool) for k in order]) if len(df) else np.zeros((0, len(order)), bool)
    flag_str = np.full(len(df), "", dtype=object)
    for i in np.flatnonzero(matrix.any(axis=1)):
        flag_str[i] = ",".join(order[j] for j in np.flatnonzero(matrix[i]))
    df["dq_flags"] = flag_str
    stats["flags"] = {k: int(matrix[:, j].sum()) for j, k in enumerate(order) if matrix[:, j].sum()}

    df["reading_date"] = df["ts"].dt.strftime("%Y-%m-%d")
    df["hour"] = df["ts"].dt.hour.astype(int)
    silver = df[SILVER_COLUMNS].sort_values(["facility_id", "ts"]).reset_index(drop=True)
    rejects = (pd.concat(reject_parts, ignore_index=True) if reject_parts
               else pd.DataFrame(columns=READING_COLUMNS + ["reject_reason"]))
    stats.update(rows_out=int(len(silver)), rows_rejected=int(len(rejects)),
                 rows_with_flags=int((flag_str != "").sum()))
    return CleaningResult(silver, rejects, stats)
