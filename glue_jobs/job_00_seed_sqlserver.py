"""GLUE JOB 0 - Source setup: put the data into SQL Server (the system we ingest FROM).

Two modes:
  --mode initial     create database GlobalPartners and load the 3 CSVs from S3 (landing/)
  --mode new_orders  add N brand-new orders timestamped "now", copied from real orders of
                     real customers, so the next incremental run has something new to pick up

Runs inside the VPC through the same Glue connection the pipeline uses, so SQL Server
never needs to be on the internet. All tables are VARCHAR (text), exactly like the CSVs:
nothing is rejected at the source; cleaning happens in PySpark later.

Job parameters: --mode --bucket --connection_name --database --new_orders (default 25)
"""
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "mode", "bucket", "connection_name", "database", "new_orders"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
job = Job(glue)
job.init(args["JOB_NAME"], args)

db = args["database"]
jc = glue.extract_jdbc_conf(args["connection_name"])
base = (jc.get("fullUrl") or jc["url"]).split(";")[0]          # jdbc:sqlserver://host:1433
opts = ";encrypt=true;trustServerCertificate=true"
url_db = f"{base};databaseName={db}{opts}"
props = {"user": jc["user"], "password": jc["password"], "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}


def run_sql(sql, url, timeout_s=300):
    """Run one DDL statement through the JDBC driver Glue already has (with a timeout, so it can't hang)."""
    jvm = sc._jvm
    t0 = datetime.now()
    print(f"SQL> {sql}", flush=True)
    jvm.java.sql.DriverManager.setLoginTimeout(30)
    conn = jvm.java.sql.DriverManager.getConnection(url + ";loginTimeout=30;socketTimeout=600000", props["user"], props["password"])
    try:
        conn.setAutoCommit(True)
        st = conn.createStatement()
        st.setQueryTimeout(timeout_s)
        st.execute(sql)
    finally:
        conn.close()
    print(f"   done in {(datetime.now() - t0).total_seconds():.1f}s", flush=True)


def counts():
    for t in ["order_items", "order_item_options", "date_dim"]:
        n = spark.read.jdbc(url_db, f"(SELECT COUNT(*) AS n FROM dbo.{t}) q", properties=props).first()["n"]
        print(f"SQL Server dbo.{t}: {n:,} rows")


if args["mode"] == "initial":
    run_sql(f"IF DB_ID('{db}') IS NULL CREATE DATABASE {db}", f"{base}{opts}")
    col_types = {
        "order_items": "APP_NAME VARCHAR(200), RESTAURANT_ID VARCHAR(50), CREATION_TIME_UTC VARCHAR(50), ORDER_ID VARCHAR(50), "
                       "USER_ID VARCHAR(50), PRINTED_CARD_NUMBER VARCHAR(50), IS_LOYALTY VARCHAR(10), CURRENCY VARCHAR(10), "
                       "LINEITEM_ID VARCHAR(50), ITEM_CATEGORY VARCHAR(400), ITEM_NAME VARCHAR(400), ITEM_PRICE VARCHAR(30), ITEM_QUANTITY VARCHAR(30)",
        "order_item_options": "ORDER_ID VARCHAR(50), LINEITEM_ID VARCHAR(50), OPTION_GROUP_NAME VARCHAR(400), OPTION_NAME VARCHAR(400), "
                              "OPTION_PRICE VARCHAR(30), OPTION_QUANTITY VARCHAR(30)",
        "date_dim": "date_key VARCHAR(20), year VARCHAR(10), month VARCHAR(10), week VARCHAR(10), day_of_week VARCHAR(20), "
                    "is_weekend VARCHAR(10), is_holiday VARCHAR(10), holiday_name VARCHAR(100)",
    }
    for t, types in col_types.items():
        # multiLine: one item name contains a line break inside quotes (data finding #7)
        df = spark.read.options(header=True, multiLine=True, escape='"').csv(f"s3://{args['bucket']}/landing/{t}.csv")
        print(f"loading dbo.{t} ...", flush=True)
        (df.write.mode("overwrite").option("createTableColumnTypes", types).option("batchsize", 5000)
           .jdbc(url_db, f"dbo.{t}", properties=props))
    counts()  # rows are in before the (optional) indexes
    for sql in ["CREATE INDEX ix_items_order ON dbo.order_items (ORDER_ID) WITH (ONLINE = OFF, MAXDOP = 1)",
                "CREATE INDEX ix_items_time ON dbo.order_items (CREATION_TIME_UTC) WITH (ONLINE = OFF, MAXDOP = 1)",
                "CREATE INDEX ix_opts_order ON dbo.order_item_options (ORDER_ID) WITH (ONLINE = OFF, MAXDOP = 1)"]:
        try:  # indexes only speed up the incremental reads; never fail the load over one
            run_sql(sql, url_db)
        except Exception as ex:
            print(f"   index skipped: {str(ex)[:300]}", flush=True)

elif args["mode"] == "new_orders":
    n = int(args["new_orders"])
    items = spark.read.jdbc(url_db, "dbo.order_items", properties=props)
    opts_tbl = spark.read.jdbc(url_db, "dbo.order_item_options", properties=props)
    picks = [r["ORDER_ID"] for r in items.where("USER_ID IS NOT NULL AND APP_NAME NOT LIKE '%DEVELOPMENT%'")
             .select("ORDER_ID").distinct().orderBy(F.rand(7)).limit(n).collect()]
    now = datetime.now(timezone.utc)
    new_oid = {o: uuid.uuid4().hex[:24] for o in picks}
    new_ts = {o: (now - timedelta(minutes=random.randint(5, 600))).strftime("%Y-%m-%dT%H:%M:%S.000Z") for o in picks}
    src_items = items.where(F.col("ORDER_ID").isin(picks)).collect()
    new_line = {r["LINEITEM_ID"]: uuid.uuid4().hex[:24] for r in src_items}
    rows = []
    for r in src_items:
        d = r.asDict()
        d.update(ORDER_ID=new_oid[d["ORDER_ID"]], CREATION_TIME_UTC=new_ts[d["ORDER_ID"]], LINEITEM_ID=new_line[d["LINEITEM_ID"]])
        rows.append(d)
    spark.createDataFrame(rows, items.schema).write.mode("append").jdbc(url_db, "dbo.order_items", properties=props)
    o_rows = []
    for r in opts_tbl.where(F.col("ORDER_ID").isin(picks)).collect():
        d = r.asDict()
        if d["LINEITEM_ID"] in new_line:
            d.update(ORDER_ID=new_oid[d["ORDER_ID"]], LINEITEM_ID=new_line[d["LINEITEM_ID"]])
            o_rows.append(d)
    if o_rows:
        spark.createDataFrame(o_rows, opts_tbl.schema).write.mode("append").jdbc(url_db, "dbo.order_item_options", properties=props)
    print(f"Added {len(picks)} new orders ({len(rows)} items, {len(o_rows)} options) timestamped today, UTC")
    counts()
job.commit()
