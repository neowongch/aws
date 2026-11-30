-- External table over plain (uncompressed) CSV files, partitioned by month
-- using partition projection. No MSCK REPAIR / ALTER TABLE ADD PARTITION /
-- Glue crawler is needed: any folder s3://<bucket>/sales/month=YYYY-MM/
-- inside the projection range is queryable as soon as files land in it.
--
-- Expected S3 layout:
--   s3://<bucket>/sales/month=2025-01/sales_20250101.csv
--   s3://<bucket>/sales/month=2025-02/sales_20250201.csv
--
-- Expected CSV layout (same column order in every file, under every month):
--   order_id,order_date,customer_name,product,quantity,unit_price,amount
--   1001,2025-01-03,Alice,Widget,2,10.50,21.00
--
-- Notes:
--   * LazySimpleSerDe (the default for ROW FORMAT DELIMITED) does NOT handle
--     quoted fields. If values may contain commas inside quotes, use
--     03_create_table_opencsv.sql instead.
--   * "month" is the partition column. It comes from the folder name and must
--     NOT be a column inside the CSV files.
--   * Replace <bucket> in both LOCATION and storage.location.template.

CREATE EXTERNAL TABLE IF NOT EXISTS csv_demo.sales (
  order_id      string,
  order_date    date,           -- must be yyyy-MM-dd in the file
  customer_name string,
  product       string,
  quantity      int,
  unit_price    decimal(10,2),
  amount        decimal(12,2)
)
PARTITIONED BY (month string)   -- values like '2025-01'
ROW FORMAT DELIMITED
  FIELDS TERMINATED BY ','
  LINES TERMINATED BY '\n'
STORED AS TEXTFILE
LOCATION 's3://<bucket>/sales/'
TBLPROPERTIES (
  'skip.header.line.count'        = '1',
  'projection.enabled'            = 'true',
  'projection.month.type'         = 'date',
  'projection.month.format'       = 'yyyy-MM',
  'projection.month.range'        = '2024-01,NOW',
  'projection.month.interval'     = '1',
  'projection.month.interval.unit'= 'MONTHS',
  'storage.location.template'     = 's3://<bucket>/sales/month=${month}/'
);
