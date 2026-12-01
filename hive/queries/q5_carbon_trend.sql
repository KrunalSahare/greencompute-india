-- Q5  Carbon emission trend (net of renewable electricity) with month-over-month change
USE greencompute;
SELECT `year`, `month`,
       ROUND(SUM(co2e_kg) / 1000.0, 1)         AS tco2e,
       ROUND(SUM(co2e_kg) / SUM(it_kwh), 4)    AS cue_kgco2e_per_kwh,
       ROUND(SUM(co2e_kg) / 1000.0 - LAG(SUM(co2e_kg) / 1000.0) OVER (ORDER BY `year`, `month`), 1) AS change_vs_prev_month_t
FROM gold_monthly_facility
GROUP BY `year`, `month`
ORDER BY `year`, `month`;
