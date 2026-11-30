-- Creates a Glue Data Catalog database to hold the CSV tables.
CREATE DATABASE IF NOT EXISTS csv_demo
COMMENT 'Athena CSV with monthly partition projection demo';
