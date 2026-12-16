"""Run SQL files (or one query) on Redshift Serverless through the Data API, as the admin user.

    python3 rs_sql.py run  ../redshift/01_gold_tables.sql [more.sql ...] [--set NAME=value ...]
    python3 rs_sql.py query "SELECT COUNT(*) FROM gold.fact_order"

Uses the admin password that Redshift keeps in Secrets Manager, so no password is typed anywhere.
"""
import os
import re
import sys
import time

import boto3

WG = os.environ.get("PROJECT", "gp-insights")
rs = boto3.client("redshift-data")
secret = boto3.client("redshift-serverless").get_namespace(namespaceName=WG)["namespace"]["adminPasswordSecretArn"]


def wait(sid, tolerate=None):
    while True:
        d = rs.describe_statement(Id=sid)
        if d["Status"] in ("FINISHED", "FAILED", "ABORTED"):
            if d["Status"] != "FINISHED":
                if tolerate and tolerate in (d.get("Error") or ""):
                    return d
                sys.exit(f"FAILED: {d.get('Error')}")
            return d
        time.sleep(1.5)


def statements(text):
    text = re.sub(r"--[^\n]*", "", text)  # drop comments
    return [s.strip() for s in text.split(";") if s.strip()]


if sys.argv[1] == "run":
    subs = dict(a.split("=", 1) for a in sys.argv[sys.argv.index("--set") + 1:]) if "--set" in sys.argv else {}
    files = [f for f in sys.argv[2:sys.argv.index("--set") if "--set" in sys.argv else None]]
    for f in files:
        sql = open(f).read()
        for k, v in subs.items():
            sql = sql.replace(k, v)
        stmts = statements(sql)
        if "grants" in f:  # one at a time, so re-running skips users that already exist
            for st in stmts:
                wait(rs.execute_statement(WorkgroupName=WG, Database="dev", SecretArn=secret, Sql=st)["Id"], tolerate="already exists")
        else:
            wait(rs.batch_execute_statement(WorkgroupName=WG, Database="dev", SecretArn=secret, Sqls=stmts)["Id"])
        print(f"ran {f}: {len(stmts)} statements OK")
else:
    d = wait(rs.execute_statement(WorkgroupName=WG, Database="dev", SecretArn=secret, Sql=sys.argv[2])["Id"])
    r = rs.get_statement_result(Id=d["Id"])
    cols = [c["name"] for c in r["ColumnMetadata"]]
    rows = [[next(iter(v.values())) if not v.get("isNull") else "" for v in rec] for rec in r["Records"]]
    w = [max(len(str(x)) for x in [c] + [row[i] for row in rows]) for i, c in enumerate(cols)]
    print("  ".join(c.ljust(w[i]) for i, c in enumerate(cols)))
    print("  ".join("-" * w[i] for i in range(len(cols))))
    for row in rows:
        print("  ".join(str(x).ljust(w[i]) for i, x in enumerate(row)))
