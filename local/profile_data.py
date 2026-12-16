"""Step 1 + 2: data-quality profile of the three source CSVs.

    python local/profile_data.py --data local/data      # full files
    python local/profile_data.py                        # bundled sample

Prints a report and writes docs/data_quality_report.md. Every check here maps to
a cleaning rule in src/gp_pipeline/transforms.py.
"""
import argparse
import os

import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=os.path.join(ROOT, "local", "sample_data"))
    a = ap.parse_args()
    oi = pd.read_csv(os.path.join(a.data, "order_items.csv"), dtype=str, keep_default_na=False, na_values=[""])
    oo = pd.read_csv(os.path.join(a.data, "order_item_options.csv"), dtype=str, keep_default_na=False, na_values=[""])
    dd = pd.read_csv(os.path.join(a.data, "date_dim.csv"), dtype=str, keep_default_na=False, na_values=[""])

    ts = pd.to_datetime(oi.CREATION_TIME_UTC, errors="coerce", utc=True, format="ISO8601")
    price = pd.to_numeric(oi.ITEM_PRICE, errors="coerce")
    qty = pd.to_numeric(oi.ITEM_QUANTITY, errors="coerce")
    oprice = pd.to_numeric(oo.OPTION_PRICE, errors="coerce")
    med = price[qty == 1].groupby(oi.ITEM_NAME[qty == 1]).median()
    multi = qty > 1
    ratio = (price[multi] / oi.ITEM_NAME[multi].map(med)).round(1)
    dd_dates = pd.to_datetime(dd.date_key, format="%d-%m-%Y", errors="coerce")
    order_days = ts.dt.tz_convert("America/New_York").dt.normalize().dt.tz_localize(None)

    checks = [
        ("order_items", "rows", len(oi)),
        ("order_items", "distinct orders / customers / restaurants",
         f"{oi.ORDER_ID.nunique():,} / {oi.USER_ID.nunique():,} / {oi.RESTAURANT_ID.nunique()}"),
        ("order_items", "order date range (UTC)", f"{ts.min()} -> {ts.max()}"),
        ("order_items", "rows with blank USER_ID (guest checkout)", f"{oi.USER_ID.isna().sum():,} ({oi.USER_ID.isna().mean():.1%})"),
        ("order_items", "rows from a DEVELOPMENT/test app", int(oi.APP_NAME.str.contains("DEVELOPMENT", na=False).sum())),
        ("order_items", "app names", oi.APP_NAME.value_counts().to_dict()),
        ("order_items", "unparseable timestamps", int(ts.isna().sum())),
        ("order_items", "duplicate LINEITEM_ID", int(oi.LINEITEM_ID.duplicated().sum())),
        ("order_items", "blank ORDER_ID or LINEITEM_ID", int((oi.ORDER_ID.isna() | oi.LINEITEM_ID.isna()).sum())),
        ("order_items", "zero / negative / non-numeric price", f"{(price == 0).sum()} / {(price < 0).sum()} / {price.isna().sum()}"),
        ("order_items", "ITEM_PRICE / typical unit price when qty>1 (2.0 at qty 2 = price is a LINE TOTAL)",
         ratio.groupby(qty[multi]).median().head(6).to_dict()),
        ("order_items", "categories containing a URL", int(oi.ITEM_CATEGORY.str.contains("http", na=False).sum())),
        ("order_items", "item names containing a line break", int(oi.ITEM_NAME.str.contains("\n", na=False).sum())),
        ("order_items", "distinct categories", sorted(oi.ITEM_CATEGORY.dropna().str.replace(r"https?://.*", "", regex=True).unique())),
        ("order_items", "loyalty flag vs card number mismatch",
         int(((oi.IS_LOYALTY == "TRUE") & oi.PRINTED_CARD_NUMBER.isna()).sum() + ((oi.IS_LOYALTY == "FALSE") & oi.PRINTED_CARD_NUMBER.notna()).sum())),
        ("order_items", "currencies", oi.CURRENCY.value_counts().to_dict()),
        ("order_item_options", "rows", len(oo)),
        ("order_item_options", "fully identical duplicate rows", int(oo.duplicated().sum())),
        ("order_item_options", "negative OPTION_PRICE rows (discounts)", int((oprice < 0).sum())),
        ("order_item_options", "zero-price option rows", int((oprice == 0).sum())),
        ("order_item_options", "OPTION_QUANTITY values", oo.OPTION_QUANTITY.value_counts().head(5).to_dict()),
        ("order_item_options", "rows whose LINEITEM_ID is not in order_items", int((~oo.LINEITEM_ID.isin(oi.LINEITEM_ID)).sum())),
        ("date_dim", "rows / years covered", f"{len(dd)} / {sorted(dd.year.unique())}"),
        ("date_dim", "date_key format", "DD-MM-YYYY text (e.g. 01-01-2023)"),
        ("date_dim", "order days NOT covered by date_dim", f"{(~order_days.dropna().isin(dd_dates)).mean():.1%} of rows"),
        ("date_dim", "holidays listed", int((dd.is_holiday == "TRUE").sum())),
    ]
    lines = ["# Data quality report", "", f"Source folder: `{a.data}`", "", "| Table | Check | Result |", "|---|---|---|"]
    for tbl, chk, val in checks:
        print(f"{tbl:<20} {chk:<75} {val}")
        lines.append(f"| {tbl} | {chk} | {str(val).replace('|', '/')} |")
    os.makedirs(os.path.join(ROOT, "docs"), exist_ok=True)
    open(os.path.join(ROOT, "docs", "data_quality_report.md"), "w").write("\n".join(lines) + "\n")
    print("\nWrote docs/data_quality_report.md")


if __name__ == "__main__":
    main()
