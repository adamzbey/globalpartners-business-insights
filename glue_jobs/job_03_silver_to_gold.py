"""GLUE JOB 3 - Model + metrics: S3 silver -> S3 gold (star schema + metric tables)

Builds every gold table with gp_pipeline.transforms.build_gold:
  dims   : dim_date, dim_restaurant, dim_item
  facts  : fact_order_line, fact_order, fact_customer_ltv_history (CLV over time)
  metrics: agg_customer_snapshot (CLV tier, RFM, churn; one partition per as_of_date),
           agg_sales_by_location/category/daypart, agg_loyalty_comparison,
           agg_location_performance, agg_discount_monthly, agg_discount_before_after

Everything except the snapshot is fully rebuilt each run (data is small, so a full
rebuild is cheap and makes every run idempotent). The snapshot partition for
as_of_date is overwritten, so history of tiers/segments builds up day by day.

Job parameters: --process_date --bucket --config_s3_uri
"""
import json
import sys
from datetime import date

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

from gp_pipeline import transforms as t

args = getResolvedOptions(sys.argv, ["JOB_NAME", "process_date", "bucket", "config_s3_uri"])
sc = SparkContext()
glue = GlueContext(sc)
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")  # Redshift COPY-friendly
job = Job(glue)
job.init(args["JOB_NAME"], args)

b = args["bucket"]
as_of = date.fromisoformat(args["process_date"])
cb, ck = args["config_s3_uri"].replace("s3://", "").split("/", 1)
conf = json.loads(boto3.client("s3").get_object(Bucket=cb, Key=ck)["Body"].read())

items = spark.read.parquet(f"s3://{b}/silver/order_items/").cache()
opts = spark.read.parquet(f"s3://{b}/silver/order_item_options/").cache()

for name, df in t.build_gold(spark, items, opts, as_of, conf).items():
    path = f"s3://{b}/gold/{name}/"
    if name == "agg_customer_snapshot":
        df.write.mode("overwrite").partitionBy("as_of_date").parquet(path)
    else:
        df.write.mode("overwrite").parquet(path)
    print(f"wrote {name}")
job.commit()
