-- Q2  Highest energy-consuming facilities (whole period)
USE greencompute;
SELECT facility_id, city, cooling_type,
       ROUND(SUM(total_kwh) / 1000000.0, 3) AS total_gwh,
       ROUND(SUM(total_kwh) / SUM(it_kwh), 3) AS pue
FROM gold_monthly_facility
GROUP BY facility_id, city, cooling_type
ORDER BY total_gwh DESC
LIMIT 10;
