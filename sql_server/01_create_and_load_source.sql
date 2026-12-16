/* =====================================================================
   SOURCE SYSTEM: SQL Server
   Creates the GlobalPartners source database and loads the 3 CSV files.

   HOW TO RUN (SSMS on Windows, or Azure Data Studio on Mac):
     1. Copy order_items.csv, order_item_options.csv, date_dim.csv to C:\gp_data\
        (on a Mac with SQL Server in Docker: docker cp them into /var/opt/mssql/data/)
     2. Change the folder in the three BULK INSERT lines if you used a different one.
     3. Run the whole script (F5).

   Why everything lands as VARCHAR first:
     The files have real data problems (a line break inside one item name, URLs
     pasted into some categories, test orders, blank user ids). Loading as text
     means NOTHING is rejected at the source; the pipeline cleans it in PySpark
     and reports exactly what it fixed. That's the "find and report" ask in Step 1.
   ===================================================================== */

IF DB_ID('GlobalPartners') IS NULL CREATE DATABASE GlobalPartners;
GO
USE GlobalPartners;
GO

DROP TABLE IF EXISTS dbo.order_items;
CREATE TABLE dbo.order_items (
    APP_NAME             VARCHAR(200),
    RESTAURANT_ID        VARCHAR(50),
    CREATION_TIME_UTC    VARCHAR(50),
    ORDER_ID             VARCHAR(50),
    USER_ID              VARCHAR(50),
    PRINTED_CARD_NUMBER  VARCHAR(50),
    IS_LOYALTY           VARCHAR(10),
    CURRENCY             VARCHAR(10),
    LINEITEM_ID          VARCHAR(50),
    ITEM_CATEGORY        VARCHAR(400),
    ITEM_NAME            VARCHAR(400),
    ITEM_PRICE           VARCHAR(30),
    ITEM_QUANTITY        VARCHAR(30)
);

DROP TABLE IF EXISTS dbo.order_item_options;
CREATE TABLE dbo.order_item_options (
    ORDER_ID           VARCHAR(50),
    LINEITEM_ID        VARCHAR(50),
    OPTION_GROUP_NAME  VARCHAR(400),
    OPTION_NAME        VARCHAR(400),
    OPTION_PRICE       VARCHAR(30),
    OPTION_QUANTITY    VARCHAR(30)
);

DROP TABLE IF EXISTS dbo.date_dim;
CREATE TABLE dbo.date_dim (
    date_key      VARCHAR(20),
    [year]        VARCHAR(10),
    [month]       VARCHAR(10),
    [week]        VARCHAR(10),
    day_of_week   VARCHAR(20),
    is_weekend    VARCHAR(10),
    is_holiday    VARCHAR(10),
    holiday_name  VARCHAR(100)
);
GO

-- FORMAT = 'CSV' (SQL Server 2017+) understands quoted values like "Soda, Juices & Kombucha"
-- and quoted values that contain a line break.
BULK INSERT dbo.order_items        FROM 'C:\gp_data\order_items.csv'
    WITH (FORMAT = 'CSV', FIRSTROW = 2, FIELDQUOTE = '"', CODEPAGE = '65001', TABLOCK);
BULK INSERT dbo.order_item_options FROM 'C:\gp_data\order_item_options.csv'
    WITH (FORMAT = 'CSV', FIRSTROW = 2, FIELDQUOTE = '"', CODEPAGE = '65001', TABLOCK);
BULK INSERT dbo.date_dim           FROM 'C:\gp_data\date_dim.csv'
    WITH (FORMAT = 'CSV', FIRSTROW = 2, FIELDQUOTE = '"', CODEPAGE = '65001', TABLOCK);
GO

-- Indexes the incremental pull uses
CREATE INDEX ix_items_order  ON dbo.order_items (ORDER_ID);
CREATE INDEX ix_items_time   ON dbo.order_items (CREATION_TIME_UTC);
CREATE INDEX ix_opts_order   ON dbo.order_item_options (ORDER_ID);
GO

-- Check the counts: expect about 203,519 / 193,017 / 365
SELECT 'order_items' AS tbl, COUNT(*) AS rows_loaded FROM dbo.order_items
UNION ALL SELECT 'order_item_options', COUNT(*) FROM dbo.order_item_options
UNION ALL SELECT 'date_dim', COUNT(*) FROM dbo.date_dim;

-- Login the AWS Glue job uses (read-only). Change the password, then put it in AWS Secrets Manager.
-- CREATE LOGIN glue_reader WITH PASSWORD = 'ChangeMe_123!';
-- CREATE USER glue_reader FOR LOGIN glue_reader;
-- ALTER ROLE db_datareader ADD MEMBER glue_reader;
