"""Run the whole pipeline on your laptop, no AWS needed.

    python local/run_local.py                       # uses local/sample_data (FAKE data: run local/make_synthetic_data.py first)
    python local/run_local.py --data local/data     # put the 3 full CSVs in local/data first

Writes Parquet to local/output/silver and local/output/gold.
Then:  DATA_SOURCE=local streamlit run dashboard/app.py
"""
import argparse
import json
import os
import shutil
import sys
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from gp_pipeline import transforms as t  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=os.path.join(ROOT, "local", "sample_data"))
    ap.add_argument("--out", default=os.path.join(ROOT, "local", "output"))
    ap.add_argument("--as-of", default=None, help="YYYY-MM-DD; default = last order date in the data")
    ap.add_argument("--config", default=os.path.join(ROOT, "config", "pipeline_config.json"))
    a = ap.parse_args()
    conf = json.load(open(a.config))

    spark = (SparkSession.builder.master("local[*]").appName("gp-local")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    read = lambda name: spark.read.options(header=True, multiLine=True, escape='"').csv(os.path.join(a.data, name + ".csv"))
    raw_items, raw_opts = read("order_items"), read("order_item_options")

    items, q_items = t.clean_order_items(raw_items, conf)
    opts, q_opts = t.clean_order_item_options(raw_opts, conf)
    items, opts = items.cache(), opts.cache()

    as_of = date.fromisoformat(a.as_of) if a.as_of else items.agg(F.max("order_date")).first()[0]
    print(f"as_of_date = {as_of}")

    if os.path.exists(a.out):
        shutil.rmtree(a.out)
    w = lambda df, path: df.coalesce(1).write.mode("overwrite").parquet(os.path.join(a.out, path))
    w(items, "silver/order_items")
    w(opts, "silver/order_item_options")
    w(q_items, "silver/quarantine_order_items")
    dq = t.dq_summary(raw_items, items, q_items, raw_opts, opts, q_opts)
    w(dq, "silver/dq_summary")
    dq.show(truncate=False)

    gold = t.build_gold(spark, items, opts, as_of, conf)
    for name, df in gold.items():
        w(df, f"gold/{name}")
        print(f"gold.{name:<28} {spark.read.parquet(os.path.join(a.out, 'gold', name)).count():>8} rows")
    print(f"\nDone. Output in {a.out}")


if __name__ == "__main__":
    main()
