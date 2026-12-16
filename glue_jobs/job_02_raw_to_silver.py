"""GLUE JOB 2 - Clean: S3 raw -> S3 silver

Reads every raw partition, types and cleans the data (logic lives in
gp_pipeline/transforms.py), de-duplicates rows re-pulled by the incremental
lookback, writes quarantine rows and a data-quality summary, and FAILS the run
if too much data is bad, so bad data never reaches the dashboard.

Job parameters: --process_date --bucket --config_s3_uri --max_quarantine_pct (default 5)
Extra python files: s3://<artifacts>/gp_pipeline.zip
"""
import json
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

from gp_pipeline import transforms as t

args = getResolvedOptions(sys.argv, ["JOB_NAME", "process_date", "bucket", "config_s3_uri", "max_quarantine_pct"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")  # Redshift COPY-friendly
job = Job(glue)
job.init(args["JOB_NAME"], args)

b, pdate = args["bucket"], args["process_date"]
cb, ck = args["config_s3_uri"].replace("s3://", "").split("/", 1)
conf = json.loads(boto3.client("s3").get_object(Bucket=cb, Key=ck)["Body"].read())

raw_items = spark.read.parquet(f"s3://{b}/raw/order_items/").drop("ingest_date")
raw_opts = spark.read.parquet(f"s3://{b}/raw/order_item_options/").drop("ingest_date")

items, q_items = t.clean_order_items(raw_items, conf)          # dedupes on lineitem_id
opts, q_opts = t.clean_order_item_options(raw_opts, conf)     # dedupes identical rows
items, opts = items.cache(), opts.cache()

items.write.mode("overwrite").parquet(f"s3://{b}/silver/order_items/")
opts.write.mode("overwrite").parquet(f"s3://{b}/silver/order_item_options/")
(q_items.withColumn("process_date", F.lit(pdate)).write.mode("overwrite").partitionBy("process_date")
        .parquet(f"s3://{b}/silver/quarantine_order_items/"))
dq = t.dq_summary(raw_items, items, q_items, raw_opts, opts, q_opts).withColumn("process_date", F.lit(pdate))
dq.write.mode("overwrite").partitionBy("process_date").parquet(f"s3://{b}/silver/dq_summary/")

d = {(r.table_name, r.check_name): r.value for r in dq.collect()}
bad_pct = 100.0 * (d[("order_items", "quarantined_rows")] - d.get(("order_items", "quarantine_test_app"), 0)) \
    / max(1, d[("order_items", "raw_rows")])
print(f"quarantined (excluding known test rows): {bad_pct:.2f}%")
if bad_pct > float(args["max_quarantine_pct"]):
    raise RuntimeError(f"Data quality gate failed: {bad_pct:.2f}% of order_items quarantined")
job.commit()
