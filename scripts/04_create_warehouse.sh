#!/bin/bash
# STEP 4 - Create the gold tables and views in Redshift, and let the Glue job and the dashboard use them.
set -euo pipefail
cd "$(dirname "$0")"; source config.sh
python3 rs_sql.py run ../redshift/01_gold_tables.sql ../redshift/02_views.sql
python3 rs_sql.py run ../redshift/03_grants.sql --set REPLACE_WITH_GlueRoleName=$(out GlueRoleName) REPLACE_WITH_DashboardRoleName=$(out DashboardRoleName)
python3 rs_sql.py query "SELECT tablename FROM pg_tables WHERE schemaname='gold' ORDER BY 1"
