-- Always filter on the partition column "month" so Athena only reads the
-- matching month folders. With partition projection, a query with no filter
-- on month reads every folder in the projection range.

-- One month
SELECT product, SUM(amount) AS revenue
FROM csv_demo.sales
WHERE month = '2025-02'
GROUP BY product;

-- A range of months (string comparison works because the format is yyyy-MM)
SELECT month, COUNT(*) AS orders, SUM(amount) AS revenue
FROM csv_demo.sales
WHERE month BETWEEN '2025-01' AND '2025-03'
GROUP BY month
ORDER BY month;

-- Row count per month (used for verification)
SELECT month, COUNT(*) AS row_count
FROM csv_demo.sales
GROUP BY month
ORDER BY month;

-- Check which S3 file each row came from (useful when debugging layout issues)
SELECT "$path", COUNT(*) AS row_count
FROM csv_demo.sales
WHERE month = '2025-01'
GROUP BY "$path";
