-- Variant for CSV files whose values may be wrapped in double quotes, e.g.
--   1003,2025-01-05,"Smith, John",Gadget,1,99.00,99.00
-- Same S3 layout and partition projection as 02_create_table_projection.sql.
--
-- OpenCSVSerDe only accepts DATE as days since 1970-01-01 (e.g. 20103) and
-- TIMESTAMP as epoch milliseconds (e.g. 1736937000000). A value such as
-- 2025-01-15 in a DATE column fails the whole query with BAD_DATA (verified).
-- So declare date/time columns as string and cast in queries:
--   CAST(order_date AS date)            -- '2025-01-15'
--   CAST(order_ts AS timestamp)         -- '2025-01-15 10:30:00'
-- OpenCSVSerDe also removes the surrounding quotes and handles "" inside
-- quoted values (e.g. "Says ""hi""" -> Says "hi").

CREATE EXTERNAL TABLE IF NOT EXISTS csv_demo.sales_quoted (
  order_id      string,
  order_date    string,
  customer_name string,
  product       string,
  quantity      int,
  unit_price    decimal(10,2),
  amount        decimal(12,2)
)
PARTITIONED BY (month string)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
  'separatorChar' = ',',
  'quoteChar'     = '"',
  'escapeChar'    = '\\'
)
STORED AS TEXTFILE
LOCATION 's3://<bucket>/sales_quoted/'
TBLPROPERTIES (
  'skip.header.line.count'        = '1',
  'projection.enabled'            = 'true',
  'projection.month.type'         = 'date',
  'projection.month.format'       = 'yyyy-MM',
  'projection.month.range'        = '2024-01,NOW',
  'projection.month.interval'     = '1',
  'projection.month.interval.unit'= 'MONTHS',
  'storage.location.template'     = 's3://<bucket>/sales_quoted/month=${month}/'
);
