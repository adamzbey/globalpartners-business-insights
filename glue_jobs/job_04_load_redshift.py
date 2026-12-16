"""GLUE JOB 4 (Python shell) - Load: S3 gold -> Redshift Serverless, then commit the watermark

For each gold table: COPY the Parquet into a staging table, then swap it into the
gold schema inside ONE transaction (dashboard never sees a half-loaded table).
The customer snapshot is delete-then-insert for the run's as_of_date only.
Only after every table loads is control/watermark.json advanced, so a failure at
any step means tomorrow's run (or a manual re-run) picks the same rows up again.

Job parameters: --process_date --bucket --workgroup --database --iam_role_arn
"""
import json
import sys
import time

import boto3
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["process_date", "bucket", "workgroup", "database", "iam_role_arn"])
rs = boto3.client("redshift-data")
s3 = boto3.client("s3")
b, pdate, role = args["bucket"], args["process_date"], args["iam_role_arn"]

FULL_REFRESH = ["dim_date", "dim_restaurant", "dim_item", "fact_order_line", "fact_order",
                "fact_customer_ltv_history", "agg_sales_by_location", "agg_sales_by_category",
                "agg_sales_by_daypart", "agg_loyalty_comparison", "agg_location_performance",
                "agg_discount_monthly", "agg_discount_before_after"]


def run(sqls):
    """Run a list of statements as one transaction and wait for it."""
    rid = rs.batch_execute_statement(WorkgroupName=args["workgroup"], Database=args["database"], Sqls=sqls)["Id"]
    while True:
        d = rs.describe_statement(Id=rid)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            break
        time.sleep(3)
    if d["Status"] != "FINISHED":
        raise RuntimeError(f"Redshift load failed: {d.get('Error')}\n{sqls}")


for tbl in FULL_REFRESH:
    run([
        f"CREATE TEMP TABLE stg_{tbl} (LIKE gold.{tbl});",
        f"COPY stg_{tbl} FROM 's3://{b}/gold/{tbl}/' IAM_ROLE '{role}' FORMAT AS PARQUET;",
        f"DELETE FROM gold.{tbl};",  # DELETE (not TRUNCATE) so the swap stays inside the transaction
        f"INSERT INTO gold.{tbl} SELECT * FROM stg_{tbl};",
    ])
    print("loaded", tbl)

# Snapshot: partition column as_of_date is in the S3 path, not the Parquet file,
# so load into a staging table without it and add it back. The staging table is built
# with CTAS from the column list (not LIKE), because LIKE copies the sort key and
# Redshift refuses to drop a sort-key column.
def query(sql):
    rid = rs.execute_statement(WorkgroupName=args["workgroup"], Database=args["database"], Sql=sql)["Id"]
    while rs.describe_statement(Id=rid)["Status"] not in ("FINISHED", "FAILED", "ABORTED"):
        time.sleep(2)
    return [[next(iter(v.values())) for v in r] for r in rs.get_statement_result(Id=rid)["Records"]]


cols = ", ".join(r[0] for r in query(
    "SELECT column_name FROM information_schema.columns WHERE table_schema = 'gold' "
    "AND table_name = 'agg_customer_snapshot' AND column_name <> 'as_of_date' ORDER BY ordinal_position"))
run([
    f"CREATE TEMP TABLE stg_snap AS SELECT {cols} FROM gold.agg_customer_snapshot WHERE 1 = 0;",
    f"COPY stg_snap FROM 's3://{b}/gold/agg_customer_snapshot/as_of_date={pdate}/' IAM_ROLE '{role}' FORMAT AS PARQUET;",
    f"DELETE FROM gold.agg_customer_snapshot WHERE as_of_date = '{pdate}';",
    f"INSERT INTO gold.agg_customer_snapshot ({cols}, as_of_date) SELECT {cols}, '{pdate}'::date FROM stg_snap;",
])
print("loaded agg_customer_snapshot", pdate)

# Commit the watermark proposed by job 1
m = json.loads(s3.get_object(Bucket=b, Key=f"control/manifests/{pdate}.json")["Body"].read())
s3.put_object(Bucket=b, Key="control/watermark.json",
              Body=json.dumps({"order_items_max_ts": m["proposed_watermark"], "committed_for": pdate}))
print("watermark committed:", m["proposed_watermark"])
