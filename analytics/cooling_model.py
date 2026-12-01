"""Optional predictive model: estimate hourly cooling energy from IT load and weather.

Linear model with cooling-type-specific slopes (numpy least squares, no ML library):
    cooling_kwh = sum_k  1[type=k] * ( a_k*IT + b_k*IT*max(0, T-22) + c_k*IT*max(0, RH-60)/40 )

EVALUATION - time-based hold-out: the model is trained on the earliest (1 - test_fraction) of the
time range and evaluated on the latest slice, never on training rows. A naive baseline (cooling =
IT x per-type mean cooling ratio, no weather) is reported alongside.

IMPORTANT: the training data are SYNTHETIC and were generated from a similar functional form, so
high scores demonstrate the methodology only. They do NOT establish real-world predictive accuracy.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

DISCLAIMER = ("Trained and tested on synthetic data generated from a related functional form; metrics demonstrate the "
              "methodology and do not establish real-world predictive accuracy.")
REF_TEMP_C, REF_HUMIDITY_PCT = 22.0, 60.0


def build_features(df: pd.DataFrame, cooling_types: list[str]) -> tuple[np.ndarray, list[str]]:
    it = df["it_kwh"].to_numpy(float)
    t_ex = np.maximum(0.0, df["temperature_c"].to_numpy(float) - REF_TEMP_C)
    h_ex = np.maximum(0.0, df["humidity_pct"].to_numpy(float) - REF_HUMIDITY_PCT) / 40.0
    cols, names = [], []
    for k in cooling_types:
        m = (df["cooling_type"].to_numpy() == k).astype(float)
        for tag, v in (("it", it), ("it_x_temp_excess", it * t_ex), ("it_x_humidity_excess", it * h_ex)):
            cols.append(m * v)
            names.append(f"{k}:{tag}")
    return np.column_stack(cols), names


@dataclass
class CoolingModel:
    cooling_types: list
    feature_names: list
    coef: np.ndarray
    metrics: dict

    def predict(self, df: pd.DataFrame) -> np.ndarray:
        X, _ = build_features(df, self.cooling_types)
        return X @ self.coef

    def to_dict(self) -> dict:
        return {"cooling_types": self.cooling_types, "coefficients": dict(zip(self.feature_names, self.coef.tolist())),
                "metrics": self.metrics, "disclaimer": DISCLAIMER}


def _scores(y: np.ndarray, pred: np.ndarray) -> dict:
    err = y - pred
    ss_res, ss_tot = float((err ** 2).sum()), float(((y - y.mean()) ** 2).sum())
    return {"mae_kwh": float(np.abs(err).mean()), "rmse_kwh": float(np.sqrt((err ** 2).mean())),
            "r2": 1.0 - ss_res / ss_tot if ss_tot > 0 else float("nan"),
            "mape_pct": float((np.abs(err) / np.maximum(np.abs(y), 1e-9)).mean() * 100.0)}


def train_and_evaluate(df: pd.DataFrame, test_fraction: float = 0.2, ridge: float = 1e-6) -> CoolingModel:
    if not 0.05 <= test_fraction <= 0.5:
        raise ValueError("test_fraction must be within [0.05, 0.5]")
    d = df.dropna(subset=["it_kwh", "cooling_kwh", "temperature_c", "humidity_pct", "cooling_type", "ts"])
    d = d[d["it_kwh"] > 0].sort_values("ts")
    cutoff = d["ts"].min() + (d["ts"].max() - d["ts"].min()) * (1 - test_fraction)
    train, test = d[d["ts"] <= cutoff], d[d["ts"] > cutoff]
    if len(train) < 100 or len(test) < 20:
        raise ValueError("not enough data for a train/test split")
    types = sorted(d["cooling_type"].unique())
    Xtr, names = build_features(train, types)
    ytr = train["cooling_kwh"].to_numpy(float)
    scale = np.maximum(np.abs(Xtr).max(axis=0), 1e-12)
    A = Xtr / scale
    coef_scaled = np.linalg.solve(A.T @ A + ridge * np.eye(A.shape[1]), A.T @ ytr)
    coef = coef_scaled / scale
    model = CoolingModel(types, names, coef, {})
    ratio = (train.groupby("cooling_type")["cooling_kwh"].sum() / train.groupby("cooling_type")["it_kwh"].sum())
    naive = test["it_kwh"].to_numpy(float) * test["cooling_type"].map(ratio).to_numpy(float)
    yte = test["cooling_kwh"].to_numpy(float)
    model.metrics = {
        "n_train": int(len(train)), "n_test": int(len(test)), "train_end": str(cutoff),
        "model": _scores(yte, model.predict(test)), "naive_baseline_no_weather": _scores(yte, naive),
        "disclaimer": DISCLAIMER}
    return model
