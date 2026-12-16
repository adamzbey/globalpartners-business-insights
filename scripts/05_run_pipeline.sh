#!/bin/bash
# STEP 5 - Run the daily pipeline once: SQL Server -> raw -> silver -> gold -> Redshift.
# Usage: bash 05_run_pipeline.sh [process_date] [full|incremental]   (default: 2024-02-20 full = first load)
set -euo pipefail
cd "$(dirname "$0")"; source config.sh
DATE=${1:-2024-02-20}; MODE=${2:-full}
SM=$(out StateMachineArn)
EX=$(aws stepfunctions start-execution --state-machine-arn $SM --input "{\"process_date\":\"$DATE\",\"load_mode\":\"$MODE\"}" --query executionArn --output text)
echo "== started $MODE run for $DATE"
last=""
while true; do
  st=$(aws stepfunctions describe-execution --execution-arn $EX --query status --output text)
  now=$(aws stepfunctions get-execution-history --execution-arn $EX --reverse-order --max-items 30 \
        --query "events[?type=='TaskStateEntered'] | [0].stateEnteredEventDetails.name" --output text 2>/dev/null | head -1)
  [ "$now" != "$last" ] && [ "$now" != "None" ] && { echo; echo "-> $now"; last=$now; }
  [ "$st" != RUNNING ] && break
  printf "."; sleep 20
done
echo; echo "== pipeline $st"
[ "$st" = SUCCEEDED ] || exit 1
python3 rs_sql.py query "SELECT 'fact_order' t, COUNT(*) n FROM gold.fact_order UNION ALL SELECT 'fact_order_line', COUNT(*) FROM gold.fact_order_line UNION ALL SELECT 'customers (snapshot)', COUNT(*) FROM gold.v_customer_current UNION ALL SELECT 'ltv history rows', COUNT(*) FROM gold.fact_customer_ltv_history ORDER BY 1"
python3 rs_sql.py query "SELECT clv_tier, COUNT(*) customers, ROUND(SUM(lifetime_value),2) revenue, ROUND(AVG(lifetime_value),2) avg_clv FROM gold.v_customer_current GROUP BY 1 ORDER BY 3 DESC"
