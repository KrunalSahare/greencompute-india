-- Q7a  Where do statistical anomalies concentrate? (rolling same-hour baseline detector)
USE greencompute;
SELECT facility_id, anomaly_type, severity,
       COUNT(*)              AS events,
       ROUND(MAX(zscore), 1) AS max_z
FROM gold_anomalies
GROUP BY facility_id, anomaly_type, severity
ORDER BY events DESC, facility_id
LIMIT 20;

-- Q7b  Facility-months whose average daily energy deviates >15% from that facility's own mean
SELECT facility_id, `year`, `month`,
       ROUND(kwh_per_day, 1)                       AS kwh_per_day,
       ROUND(facility_avg_kwh_per_day, 1)          AS facility_avg_kwh_per_day,
       ROUND((kwh_per_day / facility_avg_kwh_per_day - 1) * 100.0, 1) AS pct_vs_facility_avg
FROM (
  SELECT facility_id, `year`, `month`,
         total_kwh / days AS kwh_per_day,
         AVG(total_kwh / days) OVER (PARTITION BY facility_id) AS facility_avg_kwh_per_day
  FROM gold_monthly_facility
  WHERE days >= 25
) t
WHERE ABS(kwh_per_day / facility_avg_kwh_per_day - 1) > 0.15
ORDER BY ABS(kwh_per_day / facility_avg_kwh_per_day - 1) DESC, facility_id
LIMIT 20;
