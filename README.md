# GlobalPartners Business Insights: end-to-end data pipeline

SQL Server orders data, then an AWS data lake with PySpark on Glue, then a Redshift warehouse, then a Streamlit dashboard.
Built for the GlobalPartners Business Insights Assessment (Data Engineer Academy).

**Primary goal:** Customer Lifetime Value for every customer, recalculated daily, with the full day-by-day history.
**Secondary goals:** RFM segments, churn indicators, sales trends and seasonality, loyalty impact, location ranking, and discount effectiveness.

```
SQL Server ──Glue job 1──▶ S3 raw ──Glue job 2──▶ S3 silver ──Glue job 3──▶ S3 gold ──Glue job 4──▶ Redshift ──▶ Streamlit
             (JDBC, incremental)     (clean + DQ gate)        (star schema + metrics)      (COPY + swap)      (7 dashboards)
Step Functions runs all 4 daily (EventBridge Scheduler, 06:00 New York), retries each step, and emails on success or failure.
```

## What's in the repo

| Folder | What it is |
|---|---|
| `sql_server/` | Creates the source tables and loads the 3 CSVs (SSMS script + Python loader for AWS RDS) |
| `src/gp_pipeline/` | **All business logic** in PySpark: cleaning, star schema, CLV, RFM, churn, and the other metrics |
| `glue_jobs/` | The 4 AWS Glue jobs: thin wrappers that call `gp_pipeline` |
| `redshift/` | Warehouse tables, views (incl. `v_customer_ltv_daily`), grants |
| `orchestration/` | Step Functions state machine (retries, alerts, re-run any date) |
| `infra/` | One CloudFormation template for the whole AWS stack |
| `dashboard/` | Streamlit app with 7 pages, plus a Dockerfile |
| `local/` | Run everything on a laptop with no AWS needed; data-quality profiler; fake-data generator |
| `tests/` | pytest unit tests for the PySpark logic |
| `.github/workflows/` | CI (lint, tests, end-to-end run, template validation) and CD (deploy to AWS) |

---

## Part A: run it on your laptop (about 10 minutes)

You need Python 3.11 and Java 17 (`java -version` should work).

```bash
pip install -r requirements-dev.txt

# 1. Put the 3 full CSVs in local/data/   (or run `python local/make_synthetic_data.py` to use fake data)
python local/profile_data.py --data local/data     # Step 1-2: data quality report -> docs/data_quality_report.md
python local/run_local.py   --data local/data      # Steps 4-5: silver + gold tables -> local/output/
pytest -q                                          # 8 tests should pass

# 2. Dashboard
DATA_SOURCE=local streamlit run dashboard/app.py   # Windows PowerShell: $env:DATA_SOURCE="local"; streamlit run dashboard/app.py
```

## Part B: deploy to AWS

**1. Push the repo to GitHub.** CI runs on its own with every push.

**2. Set up GitHub to AWS access (one time).** In IAM, create an OIDC identity provider for `token.actions.githubusercontent.com`. Then create a role that trusts it for your repo, with permissions to deploy CloudFormation, IAM, S3, Glue, ECR, ECS, RDS, Redshift Serverless, Step Functions, Scheduler, SNS and KMS.
Add these repo **secrets**: `AWS_DEPLOY_ROLE_ARN`, `ALERT_EMAIL`, `VPC_ID`, `SUBNET_IDS` (3 subnets, comma-separated), `GLUE_SUBNET_AZ` (the AZ of the first subnet), `ROUTE_TABLE_ID` (the VPC main route table), and `MY_IP_CIDR` (your IP as `x.x.x.x/32`).
Add this repo **variable**: `AWS_REGION`.

**3. Deploy.** Merge to `main`, or go to **Actions → Deploy → Run workflow**. The workflow uploads the code, builds the dashboard image and deploys the stack (about 20 minutes the first time).
Then confirm the SNS email AWS sends you.

**4. Load the source data into SQL Server.**
- In the stack **Outputs**, copy `SqlServerHost`. Open `SqlServerSecretArn` in Secrets Manager and click **Retrieve secret value** to get the password.
- In SSMS, connect to that host as `gpadmin`. Run `sql_server/01_create_and_load_source.sql` **up to the BULK INSERT lines**.
- On your laptop, run: `python sql_server/load_csv_to_sqlserver.py --server <SqlServerHost> --data local/data`

**5. Create the warehouse tables (one time).** Open **Redshift → Query editor v2**, connect to the `gp-insights` workgroup and run, in order:
`redshift/01_gold_tables.sql`, then `redshift/02_views.sql`, then `redshift/03_grants.sql`.
Before running the grants file, paste in the `GlueRoleName` and `DashboardRoleName` stack outputs.

**6. First full load.** In **Step Functions → gp-insights-daily → Start execution**, use this input:
```json
{"process_date": "2024-02-20", "load_mode": "full"}
```
After that, the schedule runs it every morning in incremental mode.

**7. Open the dashboard.** The URL is the `DashboardUrl` output.

## Re-running a failed day
Find the cause in the failure email or CloudWatch. Fix it, then start an execution with `{"process_date": "YYYY-MM-DD"}`.
Every step overwrites that date's data, so re-runs never double-count. The watermark only moves forward after the Redshift load succeeds.

## Changing business rules
Edit `config/pipeline_config.json`. It holds the churn thresholds, RFM window, CLV tier cut-offs, time zone, category fixes and so on. Push the change and CI/CD ships it. No code change needed.
