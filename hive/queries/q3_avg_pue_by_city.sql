-- Q3  PUE by city. Ratio of SUMS (energy-weighted), never an average of per-row ratios.
USE greencompute;
SELECT city,
       COUNT(DISTINCT facility_id)          AS facilities,
       ROUND(SUM(total_kwh) / SUM(it_kwh), 4) AS pue
FROM gold_monthly_facility
GROUP BY city
ORDER BY pue;
