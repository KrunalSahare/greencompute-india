-- Q4  Water consumption by cooling technology
USE greencompute;
SELECT cooling_type,
       COUNT(DISTINCT facility_id)                 AS facilities,
       ROUND(SUM(water_litres) / 1000000.0, 3)     AS water_megalitres,
       ROUND(SUM(water_litres) / SUM(it_kwh), 4)   AS wue_l_per_kwh
FROM gold_monthly_facility
GROUP BY cooling_type
ORDER BY wue_l_per_kwh DESC;
