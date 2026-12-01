import pytest

from analytics import cooling_analysis as ca
from analytics.cooling_model import DISCLAIMER, train_and_evaluate
from tests.helpers import silver

KW = dict(facilities=6, days=240, seed=13, anomalies=False)


def test_model_beats_the_no_weather_baseline_on_a_time_based_holdout():
    s = silver("cm", **KW).silver
    m = train_and_evaluate(s)
    met = m.metrics
    assert met["n_train"] > met["n_test"] > 0
    assert met["model"]["mae_kwh"] < met["naive_baseline_no_weather"]["mae_kwh"]
    assert met["model"]["r2"] > met["naive_baseline_no_weather"]["r2"] and met["model"]["r2"] > 0.9
    assert met["disclaimer"] == DISCLAIMER and "synthetic" in DISCLAIMER.lower()


def test_training_is_deterministic_and_predicts_sensible_values():
    s = silver("cm", **KW).silver
    a, b = train_and_evaluate(s), train_and_evaluate(s)
    assert a.coef.tolist() == b.coef.tolist()
    pred = a.predict(s.head(500))
    assert (pred > 0).mean() > 0.99 and len(pred) == 500
    assert "coefficients" in a.to_dict()


def test_test_set_is_strictly_later_than_training_set():
    s = silver("cm", **KW).silver
    m = train_and_evaluate(s, test_fraction=0.25)
    cutoff = __import__("pandas").Timestamp(m.metrics["train_end"])
    assert (s["ts"] > cutoff).sum() >= m.metrics["n_test"]
    assert m.metrics["n_train"] == int((s["ts"] <= cutoff).sum()) or m.metrics["n_train"] <= int((s["ts"] <= cutoff).sum())


def test_invalid_split_or_tiny_data_raise():
    s = silver("cm", **KW).silver
    with pytest.raises(ValueError):
        train_and_evaluate(s, test_fraction=0.9)
    with pytest.raises(ValueError, match="not enough data"):
        train_and_evaluate(s.head(50))


def test_temperature_response_and_correlations():
    s = silver("cm", **KW).silver
    tr = ca.temperature_response(s)
    assert {"cooling_type", "temp_bin", "cooling_per_it_kwh", "hours"} <= set(tr.columns) and (tr["hours"] > 0).all()
    cor = ca.driver_correlations(s).set_index("cooling_type")
    assert "all" in cor.index
    for k in cor.index.drop("all"):
        if k in ("air_cooled_crac", "free_cooling_hybrid", "liquid_cooling", "chilled_water"):
            assert cor.loc[k, "corr_cooling_intensity_vs_temperature"] > 0.3
