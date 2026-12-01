# Anomaly detection

Implementation: `analytics/anomaly_detection.py` (pandas) and `spark/analytics/anomaly_detection.py` (Spark window functions); parameters in `common/anomaly_params.py`.

## Method (explainable statistics)

For each facility and each hour of day, the **baseline** for an observation is the mean and sample standard deviation of the previous up to 7
observations at the same hour (about the previous week), requiring at least 5. The current value is excluded.

```
z = (x - baseline_mean) / max(baseline_std, floor_metric x |baseline_mean|)
```
| Series | Type | Rule | floor |
|---|---|---|---:|
| total energy kWh | `energy_spike` | z >= 4 | 5% |
| cooling kWh / IT kWh | `cooling_anomaly` | z >= 4 | 10% |
| water L / IT kWh | `water_anomaly` | z >= 4 | 20% |
| PUE | `high_pue` | z >= 4 **or** PUE > 2.0 | 5% |
| gaps in the hourly series | `missing_readings` | at least 1 missing hour | n/a |

Severity: critical z >= 10; high z >= 6 (or PUE > 2.0); otherwise warning. Gaps: 1-3 h warning, 4-12 h high, 13+ h critical.
Only upward deviations are flagged. Every anomaly row carries observed value, baseline mean/std, z-score and a plain-language explanation.

Why same-hour: it removes the daily load cycle without a model. Why a floor: with at most 7 baseline points the sample std can be tiny by chance, so a steady signal would otherwise produce huge z-scores.

## Measured quality (synthetic data, injected faults)

Evaluation uses the ground-truth file that the generator writes separately (the detector never sees it). Parameters were tuned on seed 42 and checked on seed 11.

| Measure | Seed 42 (tuned) | Seed 11 (unseen) |
|---|---:|---:|
| Event recall: energy spike / cooling fault / water anomaly / missing hours | 1.00 / 1.00 / 1.00 / 0.997 | 1.00 / 1.00 / 0.985 / 0.995 |
| Hour-level precision (flagged hours inside an injected event) | 1.00 | 1.00 |
| Hour-level recall (spike / cooling / water) | 1.00 / 0.988 / 0.969 | 0.993 / 0.98 / 0.965 |
| False alarms on clean data (175,200 hours, no injected faults) | 0 | n/a |

**History worth knowing:** the first version used a 3% floor for every metric and flagged about 3,700 events for roughly 190 injected ones. Event recall was ~100% but precision was poor: ordinary weather-driven drift in the cooling ratio scored above 4 sigma. Measuring the false-alarm rate on clean data and giving each metric a floor matched to its natural variability removed the false alarms. (Event counts and hour counts are not directly comparable; that is why precision is measured at hour level.)

**Caveats.** Injected faults are strong (energy 1.2x-1.5x, cooling 1.8x-3x, water 3x-8x). Real faults are subtler, correlated and non-stationary, so these numbers say nothing about real-world performance. Methods such as isolation forests or seasonal decomposition are listed as extensions; this baseline is deliberately simple and explainable.
The streaming consumer (`ingestion/kafka/messages.StreamingProcessor`) applies the same energy-spike rule and is tested to flag exactly the same hours as the batch detector.
