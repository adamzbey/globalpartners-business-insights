"""GLUE JOB 1 - Ingest: SQL Server -> S3 raw (Parquet, partitioned by ingest_date)

Incremental by default: pulls order_items created after the last successful
watermark (minus a lookback window to catch late-arriving rows), plus every
option row that belongs to those orders. Re-running the same process_date
overwrites the same partition, so a failed day can simply be re-run.

Job parameters
  --process_date   YYYY-MM-DD (Step Functions passes the run date)
  --load_mode      incremental | full
  --bucket         data lake bucket name
  --connection_name  Glue JDBC connection to SQL Server (its password lives in Secrets Manager)
  --database       SQL Server database name (default GlobalPartners)
  --lookback_days  default 2
"""
import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "process_date", "load_mode", "bucket", "connection_name", "database", "lookback_days"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
job = Job(glue)
job.init(args["JOB_NAME"], args)

s3 = boto3.client("s3")
bucket, pdate = args["bucket"], args["process_date"]
# Credentials come from the Glue connection (backed by Secrets Manager): nothing in code or logs.
jc = glue.extract_jdbc_conf(args["connection_name"])
jdbc_url = jc.get("fullUrl") or jc["url"]
if "databaseName" not in jdbc_url:
    jdbc_url += f";databaseName={args['database']}"
jdbc_url += ";encrypt=true;trustServerCertificate=true"  # TLS in transit (use a trusted cert in production)
props = {"user": jc["user"], "password": jc["password"], "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}


def read_watermark():
    try:
        obj = s3.get_object(Bucket=bucket, Key="control/watermark.json")
        return json.loads(obj["Body"].read())["order_items_max_ts"]
    except s3.exceptions.NoSuchKey:
        return None


def query(sql):
    return spark.read.jdbc(jdbc_url, f"({sql}) AS q", properties=props)


wm = read_watermark()
full = args["load_mode"] == "full" or wm is None
lookback = int(args.get("lookback_days") or 2)

if full:
    items_sql = "SELECT * FROM dbo.order_items"
    opts_sql = "SELECT * FROM dbo.order_item_options"
else:
    # timestamps are ISO-8601 text ending in Z, so compare them as datetimeoffset
    since = f"DATEADD(day, -{lookback}, CAST('{wm}' AS datetimeoffset))"
    ts = "TRY_CAST(CREATION_TIME_UTC AS datetimeoffset)"
    items_sql = f"SELECT * FROM dbo.order_items WHERE {ts} > {since}"
    opts_sql = ("SELECT o.* FROM dbo.order_item_options o WHERE o.ORDER_ID IN ("
                f"SELECT ORDER_ID FROM dbo.order_items WHERE {ts} > {since})")

counts = {}
for name, sql in [("order_items", items_sql), ("order_item_options", opts_sql), ("date_dim", "SELECT * FROM dbo.date_dim")]:
    df = query(sql)
    # keep everything as string in raw: typing happens in silver, so nothing is lost here
    df = df.select([df[c].cast("string").alias(c.upper()) for c in df.columns])
    df = df.withColumn("ingest_date", F.lit(pdate))
    (df.write.mode("overwrite").partitionBy("ingest_date")
       .parquet(f"s3://{bucket}/raw/{name}/"))  # bucket default encryption = SSE-KMS
    counts[name] = df.count()

# New high-water mark is only *proposed* here; job 4 commits it after the load succeeds.
mx = query("SELECT CONVERT(varchar(40), MAX(TRY_CAST(CREATION_TIME_UTC AS datetimeoffset)), 127) AS m FROM dbo.order_items").first()["m"]
manifest = {"process_date": pdate, "mode": "full" if full else "incremental", "previous_watermark": wm,
            "proposed_watermark": str(mx), "row_counts": counts}
s3.put_object(Bucket=bucket, Key=f"control/manifests/{pdate}.json", Body=json.dumps(manifest, indent=2))
print(json.dumps(manifest))
job.commit()
