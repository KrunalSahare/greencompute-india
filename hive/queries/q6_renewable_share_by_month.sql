-- Q6  Renewable electricity share by month
USE greencompute;
SELECT `year`, `month`,
       ROUND(SUM(renewable_kwh) / SUM(total_kwh) * 100.0, 2) AS renewable_share_pct
FROM gold_monthly_facility
GROUP BY `year`, `month`
ORDER BY `year`, `month`;
