-- Q8  Year-over-year change in monthly energy, per facility (same calendar month, previous year)
USE greencompute;
SELECT facility_id, `year`, `month`,
       ROUND(total_kwh, 1) AS total_kwh,
       ROUND(LAG(total_kwh) OVER (PARTITION BY facility_id, `month` ORDER BY `year`), 1) AS prev_year_kwh,
       ROUND((total_kwh / LAG(total_kwh) OVER (PARTITION BY facility_id, `month` ORDER BY `year`) - 1) * 100.0, 2) AS yoy_pct
FROM gold_monthly_facility
ORDER BY facility_id, `year`, `month`;
