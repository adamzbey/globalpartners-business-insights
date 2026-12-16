#!/bin/bash
# STEP 3 - Load the 3 CSVs into SQL Server (the source system), using Glue job 0 inside the VPC.
set -euo pipefail
cd "$(dirname "$0")"; source config.sh
glue_run ${PROJECT}-00-seed-sqlserver --arguments '{"--mode":"initial"}'
