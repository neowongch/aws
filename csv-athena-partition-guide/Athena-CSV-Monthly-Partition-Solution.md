# Solution: Querying CSV Files in Amazon S3 with Amazon Athena, Partitioned by Month

## 1. Question and answer

**Question:** Can Amazon Athena query CSV files stored in Amazon S3, and can the data be partitioned by month?

**Answer:** Yes. Athena queries CSV files in place in S3, with no loading or copying. You define an external table in the AWS Glue Data Catalog that describes the columns and points to an S3 folder. Athena reads the files when a query runs, and you are charged for the data each query scans.

For monthly partitioning, we recommend storing each month in its own S3 folder and using Athena **partition projection**. With partition projection, a new month's data is queryable as soon as the files are uploaded. You don't need to add partitions, run `MSCK REPAIR TABLE`, or schedule a Glue crawler.

We tested this design on Athena engine version 3 with uncompressed CSV files. Section 7 lists the test results.

## 2. Solution design

```
                     Amazon S3                                AWS Glue Data Catalog
 s3://<bucket>/sales/                                          table: sales
   month=2025-01/  sales_20250101.csv, sales_20250102.csv      columns + CSV format
   month=2025-02/  sales_20250201.csv, ...         <------     partition projection on "month"
   month=2025-03/  ...                                                   ^
                                                                         |
                                                                  Amazon Athena
                                                          SELECT ... WHERE month = '2025-02'
                                                          -> reads only month=2025-02/
```

| Component | Design choice | Reason |
|---|---|---|
| Storage | One S3 folder per month, named `month=YYYY-MM` | Lets Athena read only the months a query asks for |
| Table | Athena external table over the S3 folder | Data stays in S3, and no load step is needed |
| Partition key | `month`, a string such as `2025-01` | Easy to filter, and month ranges work with `BETWEEN` |
| Partition management | Partition projection, date type, format `yyyy-MM`, range from your first month to `NOW` | New months are picked up automatically, with no maintenance |
| CSV parser | LazySimpleSerDe for unquoted files, OpenCSVSerDe for files with quoted values | LazySimpleSerDe is faster and supports native date types. OpenCSVSerDe is needed when values are wrapped in quotes. |

## 3. CSV file requirements

### 3.1 Every file must have the same column layout

All CSV files under the table's S3 location, including every month folder, must have the same columns in the same order. Athena reads columns by position, not by the names in the header row.

Athena doesn't report an error when a file has a different layout. It returns wrong results instead. We verified this behavior in testing:

| File differs from the table by... | What Athena returns |
|---|---|
| Columns in a different order | Values appear in the wrong columns. Where the type doesn't fit (for example, text in an `int` column), the value becomes NULL. |
| A missing last column | NULL for that column |
| An extra column at the end | The extra column is ignored |
| Different header names | No effect. The header row is skipped, not read. |

To add a column later, add it at the end of both the files and the table definition (`ALTER TABLE ... ADD COLUMNS`). Older files then return NULL for the new column. Don't insert, remove, or reorder columns in the middle.

If you have data sets with different layouts, store them under different S3 prefixes and create one table for each.

### 3.2 Format rules

| Item | Requirement |
|---|---|
| Encoding | UTF-8 |
| Delimiter | One fixed character, usually a comma |
| Line endings | LF (Unix) or CRLF (Windows). Both work. |
| Header row | Optional. If present, set `'skip.header.line.count'='1'` on the table. Every file must then have exactly one header line. |
| Quoted values | If any value is wrapped in quotes, for example `"Smith, John"`, use OpenCSVSerDe (section 5.2) |
| Line breaks inside a value | Not supported. Each record must be on one line. |
| Dates | `yyyy-MM-dd`, for example `2025-01-15` |
| Timestamps | `yyyy-MM-dd HH:mm:ss` or `yyyy-MM-dd HH:mm:ss.SSS`, for example `2025-01-15 10:30:00` |
| Numbers | Plain digits with `.` as the decimal point. No thousands separators or currency symbols. |
| File size | Aim for 128 MB to 1 GB per file. Many small files (a few KB each) make queries slower. |
| Other files in the folder | Athena reads every file under the table location as data, except files whose names start with `_` or `.`. Keep other files (manifests, logs, readmes) out of the table folders. |

Example file (`month=2025-01/sales_20250101.csv`):

```
order_id,order_date,customer_name,product,quantity,unit_price,amount
100001,2025-01-03,Alice,Widget,2,10.50,21.00
100002,2025-01-03,Bob,Gadget,1,99.00,99.00
```

## 4. S3 folder structure

```
s3://<bucket>/sales/                                   <- table LOCATION
s3://<bucket>/sales/month=2025-01/sales_20250101.csv
s3://<bucket>/sales/month=2025-01/sales_20250102.csv
s3://<bucket>/sales/month=2025-02/sales_20250201.csv
s3://<bucket>/sales/month=2025-03/...
```

Rules:

1. **Name each month folder exactly `month=YYYY-MM`.** Data in a folder named `month=2025-1` or `month=202501` doesn't appear in query results, and Athena doesn't report an error.
2. **Don't put the `month` column inside the CSV files.** Athena takes its value from the folder name.
3. **Don't put data files directly in the table location** (`s3://<bucket>/sales/`). Athena doesn't read them.
4. **You can add files at any time.** A month folder can hold any number of files, and you can keep adding to the current month, for example one file per day.

## 5. Implementation

Run these statements in the Athena query editor, or with `aws athena start-query-execution`. Replace `<bucket>` with your bucket name, and rename the database, table, and columns to match your data.

### Step 1: Set a query result location

In the Athena console, open **Workgroups**, choose your workgroup (for example `primary`), choose **Edit**, and set **Query result location** to an S3 path such as `s3://<results-bucket>/athena-results/`. This applies to every user and tool that uses the workgroup.

### Step 2: Create the database

```sql
CREATE DATABASE IF NOT EXISTS csv_demo;
```

### Step 3a: Create the table (CSV without quoted values)

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS csv_demo.sales (
  order_id      string,
  order_date    date,
  customer_name string,
  product       string,
  quantity      int,
  unit_price    decimal(10,2),
  amount        decimal(12,2)
)
PARTITIONED BY (month string)
ROW FORMAT DELIMITED
  FIELDS TERMINATED BY ','
  LINES TERMINATED BY '\n'
STORED AS TEXTFILE
LOCATION 's3://<bucket>/sales/'
TBLPROPERTIES (
  'skip.header.line.count'         = '1',
  'projection.enabled'             = 'true',
  'projection.month.type'          = 'date',
  'projection.month.format'        = 'yyyy-MM',
  'projection.month.range'         = '2024-01,NOW',
  'projection.month.interval'      = '1',
  'projection.month.interval.unit' = 'MONTHS',
  'storage.location.template'      = 's3://<bucket>/sales/month=${month}/'
);
```

What the partition projection properties do:

| Property | Value | Meaning |
|---|---|---|
| `projection.enabled` | `true` | Athena works out the partitions from these properties instead of looking them up in the Glue Data Catalog |
| `projection.month.type` | `date` | The `month` values are dates |
| `projection.month.format` | `yyyy-MM` | How the dates appear in folder names, for example `2025-01` |
| `projection.month.range` | `2024-01,NOW` | The first month of data, then `NOW`, so every new month is included automatically. Set the start to your earliest month. |
| `projection.month.interval` and `.interval.unit` | `1`, `MONTHS` | There is one partition per month |
| `storage.location.template` | `s3://<bucket>/sales/month=${month}/` | Where each month's files are stored |

`SHOW PARTITIONS` returns nothing for a projection table. That's expected, because the partitions are not stored in the catalog.

### Step 3b: Create the table (CSV with quoted values)

Use this version if your files contain quoted values, for example:

```
"200001","2025-01-10","Smith, John","Widget","2","10.50","21.00"
```

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS csv_demo.sales_quoted (
  order_id      string,
  order_date    string,      -- dates as string; see note below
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
  'skip.header.line.count'         = '1',
  'projection.enabled'             = 'true',
  'projection.month.type'          = 'date',
  'projection.month.format'        = 'yyyy-MM',
  'projection.month.range'         = '2024-01,NOW',
  'projection.month.interval'      = '1',
  'projection.month.interval.unit' = 'MONTHS',
  'storage.location.template'      = 's3://<bucket>/sales_quoted/month=${month}/'
);
```

OpenCSVSerDe removes the surrounding quotes. It also reads a doubled quote inside a value as one quote character, so `"Says ""hi"""` becomes `Says "hi"`.

**Note on dates:** with OpenCSVSerDe, a `date` column only accepts the number of days since 1970-01-01, and a `timestamp` column only accepts epoch milliseconds. If a file contains `2025-01-15` and the column is declared `date`, the whole query fails with a `BAD_DATA` error. Declare date and time columns as `string` and convert them in queries, or create a view that does the conversion once:

```sql
CREATE OR REPLACE VIEW csv_demo.sales_quoted_v AS
SELECT order_id,
       CAST(order_date AS date) AS order_date,
       customer_name, product, quantity, unit_price, amount, month
FROM csv_demo.sales_quoted;
```

If you use the unquoted table in step 3a, don't wrap values in quotes. The default parser (LazySimpleSerDe) keeps the quote characters as part of the value and splits `"Smith, John"` into two columns. Every later column then shifts by one position.

### Step 4: Upload data

Upload the files into the month folders, for example:

```bash
aws s3 cp sales_20250101.csv s3://<bucket>/sales/month=2025-01/
```

The data is queryable as soon as the upload finishes.

## 6. Querying

Always include a filter on `month`. That filter decides which folders Athena reads, and so how much data is scanned and billed.

```sql
-- One month
SELECT product, SUM(amount) AS revenue
FROM csv_demo.sales
WHERE month = '2025-02'
GROUP BY product;

-- A range of months
SELECT month, COUNT(*) AS orders, SUM(amount) AS revenue
FROM csv_demo.sales
WHERE month BETWEEN '2025-01' AND '2025-03'
GROUP BY month
ORDER BY month;

-- A date range inside one month: add the month filter as well
SELECT COUNT(*)
FROM csv_demo.sales
WHERE month = '2025-02'
  AND order_date BETWEEN DATE '2025-02-01' AND DATE '2025-02-14';
```

A filter on a date column inside the files, such as `order_date`, does not limit which folders are read. Without a `month` filter, Athena reads every month.

## 7. Verification

### 7.1 Checks to run after setup

1. **Every month appears, with the expected row counts**

   ```sql
   SELECT month, COUNT(*) AS row_count
   FROM csv_demo.sales
   GROUP BY month
   ORDER BY month;
   ```

   If a month is missing, check that its folder name matches `month=YYYY-MM` exactly.

2. **Every expected file is being read**

   ```sql
   SELECT "$path" AS file, COUNT(*) AS row_count
   FROM csv_demo.sales
   WHERE month = '2025-01'
   GROUP BY 1
   ORDER BY 1;
   ```

3. **No unexpected NULLs.** NULLs here point to a file with the wrong column layout or value format.

   ```sql
   SELECT "$path" AS file, COUNT(*) AS bad_rows
   FROM csv_demo.sales
   WHERE month = '2025-01'
     AND (order_date IS NULL OR quantity IS NULL OR amount IS NULL)
   GROUP BY 1;
   ```

4. **Partition filtering works.** Run the same query with and without `WHERE month = '...'`, and compare **Data scanned** in the query results panel. The filtered query should scan only that month's share of the data.

### 7.2 Test results

We tested the design with synthetic sales data covering 3 months of equal size (1,000 rows per month, 2 files per month):

| Test | Result |
|---|---|
| Row counts per month | Matched the source. Header rows were not counted. |
| `WHERE month = '2025-02'` | Scanned 33% of the data |
| `WHERE month BETWEEN '2025-02' AND '2025-03'` | Scanned 67% of the data |
| Filter on `order_date` only, no `month` filter | Scanned 100% of the data |
| New month folder uploaded | Queryable immediately, with no other steps |
| Files with swapped, missing, or extra columns | No error. Returned wrong values or NULL, as described in section 3.1. |
| Quoted values with OpenCSVSerDe | Parsed correctly, including embedded commas and doubled quotes |
| Quoted values with LazySimpleSerDe | Values split, columns shifted, and most columns returned NULL |
| CRLF (Windows) line endings | Parsed correctly |
| ISO dates and timestamps with LazySimpleSerDe | Parsed correctly. `2025/01/15` returned NULL. |
| ISO dates with OpenCSVSerDe in a `date` column | Query failed with `BAD_DATA`. Reading them as `string` and using `CAST` worked. |
| File at the table root, file name starting with `_`, folders named `month=2025-5` or `month=202506` | Not read |

## 8. Operational notes and recommendations

- **Cost:** Athena charges by the amount of data scanned, with a 10 MB minimum per query. Filtering on `month` is the main way to control cost with CSV data.
- **Access:** the users or roles that run queries need:
  - Athena permissions on the workgroup
  - Glue Data Catalog read access to the database and table
  - S3 `ListBucket` and `GetObject` on the data location
  - Read and write access to the query result location

  Scope these permissions to the specific bucket, prefix, database, and workgroup.
- **Query results:** add an S3 lifecycle rule to the result location to expire old results.
- **Projection range:** with `NOW` as the end of the range, a query with no `month` filter lists every month from the start of the range. Keep the start close to your earliest data.
- **Data quality:** run the NULL check in section 7.1 after each new data feed, or after any change to the export process that produces the files.
- **Performance at scale:** if the same data is queried often, consider converting it to Parquet with a `CREATE TABLE AS SELECT` (CTAS) query or an `INSERT INTO` query. Parquet is columnar and compressed, so queries usually scan much less data than with CSV.

## 9. References

- [CSV SerDe options in Athena](https://docs.aws.amazon.com/athena/latest/ug/serde-csv-choices.html)
- [LazySimpleSerDe for CSV, TSV, and custom-delimited files](https://docs.aws.amazon.com/athena/latest/ug/lazy-simple-serde.html)
- [OpenCSVSerDe for processing CSV](https://docs.aws.amazon.com/athena/latest/ug/csv-serde.html)
- [Partition projection with Amazon Athena](https://docs.aws.amazon.com/athena/latest/ug/partition-projection.html)
- [Partitioning data in Athena](https://docs.aws.amazon.com/athena/latest/ug/partitions.html)
- [Top 10 performance tuning tips for Amazon Athena](https://aws.amazon.com/blogs/big-data/top-10-performance-tuning-tips-for-amazon-athena/)
