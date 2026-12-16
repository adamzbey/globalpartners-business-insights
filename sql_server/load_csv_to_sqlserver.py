"""Load the 3 CSVs into SQL Server from any laptop (works for local SQL Server AND the AWS RDS one).

1. Run sql_server/01_create_and_load_source.sql in SSMS first, but ONLY the CREATE part
   (stop before the BULK INSERT lines if your server is on AWS RDS).
2. pip install pyodbc pandas   (and install "ODBC Driver 18 for SQL Server")
3. python sql_server/load_csv_to_sqlserver.py --server <SqlServerHost output> --user gpadmin --data local/data
"""
import argparse
import getpass
import os

import pandas as pd
import pyodbc

ap = argparse.ArgumentParser()
ap.add_argument("--server", required=True)
ap.add_argument("--user", default="gpadmin")
ap.add_argument("--database", default="GlobalPartners")
ap.add_argument("--data", default="local/data")
a = ap.parse_args()
pw = getpass.getpass("SQL Server password: ")
cn = pyodbc.connect(f"DRIVER={{ODBC Driver 18 for SQL Server}};SERVER={a.server},1433;DATABASE={a.database};"
                    f"UID={a.user};PWD={pw};Encrypt=yes;TrustServerCertificate=yes")
cur = cn.cursor()
cur.fast_executemany = True
for table in ["order_items", "order_item_options", "date_dim"]:
    df = pd.read_csv(os.path.join(a.data, table + ".csv"), dtype=str, keep_default_na=False)
    cur.execute(f"TRUNCATE TABLE dbo.{table}")
    sql = f"INSERT INTO dbo.{table} VALUES ({','.join('?' * len(df.columns))})"
    rows = [tuple(None if v == "" else v for v in r) for r in df.itertuples(index=False)]
    for i in range(0, len(rows), 5000):
        cur.executemany(sql, rows[i:i + 5000])
        cn.commit()
    print(f"{table}: {len(rows):,} rows loaded")
