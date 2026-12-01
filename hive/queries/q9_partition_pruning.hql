-- Q9  Partition pruning (HiveQL only).  Run with:  beeline ... --hivevar year=2024 --hivevar month=3 -f this_file
-- gold_monthly_facility is PARTITIONED BY (year, month): a predicate on both partition columns lets Hive read
-- only the matching HDFS directory .../gold_monthly_facility/year=2024/month=3/ instead of scanning every month.
USE greencompute;

-- The plan lists exactly which partitions will be read ("input_partitions"):
EXPLAIN DEPENDENCY
SELECT facility_id, total_kwh FROM gold_monthly_facility WHERE `year` = ${hivevar:year} AND `month` = ${hivevar:month};

-- Compare with a query that cannot prune (no partition predicate) -> every partition is listed:
EXPLAIN DEPENDENCY
SELECT facility_id, total_kwh FROM gold_monthly_facility WHERE facility_id LIKE 'DC-MUM%';

-- The pruned query itself
SELECT facility_id, ROUND(total_kwh, 1) AS total_kwh, ROUND(pue, 3) AS pue
FROM gold_monthly_facility
WHERE `year` = ${hivevar:year} AND `month` = ${hivevar:month}
ORDER BY total_kwh DESC;
