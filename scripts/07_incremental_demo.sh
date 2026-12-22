#!/bin/bash
# STEP 7 - Prove the incremental load: add 25 new orders "today" in SQL Server, run today's pipeline,
# (new orders are stamped up to 10 hours back, so some land on yesterday's date)
# and watch those customers' lifetime value grow and their status flip to Active. Customer IDs are shortened on screen.
set -euo pipefail
cd "$(dirname "$0")"; source config.sh
TODAY=$(date -u +%F)
glue_run ${PROJECT}-00-seed-sqlserver --arguments '{"--mode":"new_orders","--new_orders":"25"}'
bash 05_run_pipeline.sh $TODAY incremental
aws s3 cp s3://$LAKE/control/manifests/$TODAY.json - | python3 -m json.tool
python3 rs_sql.py query "SELECT as_of_date, churn_status, COUNT(*) customers FROM gold.agg_customer_snapshot GROUP BY 1,2 ORDER BY 1,2"
python3 rs_sql.py query "SELECT '...' || RIGHT(h.user_id, 6) AS customer, h.valid_from, h.day_revenue, h.cumulative_ltv, h.cumulative_orders FROM gold.fact_customer_ltv_history h WHERE h.valid_from >= DATEADD(day, -1, '$TODAY'::date) ORDER BY h.cumulative_ltv DESC LIMIT 10"
