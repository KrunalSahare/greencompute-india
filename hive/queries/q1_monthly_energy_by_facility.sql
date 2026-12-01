-- Q1  Monthly electricity consumption by facility
USE greencompute;
SELECT facility_id, `year`, `month`, days,
       ROUND(it_kwh, 1)    AS it_kwh,
       ROUND(cooling_kwh, 1) AS cooling_kwh,
       ROUND(total_kwh, 1) AS total_kwh,
       ROUND(pue, 3)       AS pue
FROM gold_monthly_facility
ORDER BY facility_id, `year`, `month`;
