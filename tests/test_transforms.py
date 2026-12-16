"""Unit tests for the PySpark logic. Run:  pytest -q   (GitHub Actions runs these on every push)."""
import os
import sys
from datetime import date

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from pyspark.sql import SparkSession  # noqa: E402

from gp_pipeline import transforms as t  # noqa: E402
from gp_pipeline.holidays import us_federal_holidays  # noqa: E402

ITEM_COLS = ["APP_NAME", "RESTAURANT_ID", "CREATION_TIME_UTC", "ORDER_ID", "USER_ID", "PRINTED_CARD_NUMBER",
             "IS_LOYALTY", "CURRENCY", "LINEITEM_ID", "ITEM_CATEGORY", "ITEM_NAME", "ITEM_PRICE", "ITEM_QUANTITY"]
OPT_COLS = ["ORDER_ID", "LINEITEM_ID", "OPTION_GROUP_NAME", "OPTION_NAME", "OPTION_PRICE", "OPTION_QUANTITY"]


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def data(spark):
    A = "Alltown Fresh"
    items = [
        # customer U1: 3 orders, loyalty member
        (A, "R1", "2024-01-01T15:00:00.000Z", "O1", "U1", "678", "TRUE", "USD", "L1", "Breakfast", "Bagel\\*", "11.98", "2"),
        (A, "R1", "2024-01-10T15:00:00.000Z", "O2", "U1", "678", "TRUE", "USD", "L2", "Salads", "Greek Salad", "10.00", "1"),
        (A, "R2", "2024-02-01T15:00:00.000Z", "O3", "U1", "678", "TRUE", "USD", "L3", "Bowls0", "Bowl", "12.00", "1"),
        # customer U2: one order with a discount option
        (A, "R2", "2024-01-05T15:00:00.000Z", "O4", "U2", "", "FALSE", "USD", "L4", "BBQ Plateshttps://x.com/a", "Plate", "20.00", "1"),
        # guest order (no user)
        (A, "R1", "2024-01-06T15:00:00.000Z", "O5", "", "", "FALSE", "USD", "L5", "Drip C", "Coffee", "2.50", "1"),
        # duplicate line item -> dropped
        (A, "R1", "2024-01-06T15:00:00.000Z", "O5", "", "", "FALSE", "USD", "L5", "Drip C", "Coffee", "2.50", "1"),
        # test app -> quarantined
        ("Alltown Fresh - DEVELOPMENT", "R9", "2024-01-06T15:00:00.000Z", "O6", "U3", "", "FALSE", "USD", "L6", "X", "Y", "1.00", "1"),
        # bad timestamp -> quarantined
        (A, "R1", "not-a-date", "O7", "U3", "", "FALSE", "USD", "L7", "X", "Y", "1.00", "1"),
    ]
    opts = [
        ("O1", "L1", "Cheese", "Add Cheese", "1.00", "1"),
        ("O4", "L4", "Promo", "$5 Off", "-5.00", "1"),
        ("O4", "L4", "Side", "Slaw", "0.50", "1"),
        ("O4", "L4", "Side", "Slaw", "0.50", "1"),  # identical duplicate -> dropped
    ]
    raw_i = spark.createDataFrame(items, ITEM_COLS)
    raw_o = spark.createDataFrame(opts, OPT_COLS)
    ci, qi = t.clean_order_items(raw_i)
    co, qo = t.clean_order_item_options(raw_o)
    gold = t.build_gold(spark, ci, co, date(2024, 2, 20))
    return {"ci": ci, "qi": qi, "co": co, "gold": gold}


def test_cleaning(data):
    assert data["ci"].count() == 5                      # 8 rows - 1 dup - 1 test app - 1 bad ts
    assert {r.dq_reason for r in data["qi"].collect()} == {"test_app", "bad_timestamp"}
    names = {r.item_name for r in data["ci"].collect()}
    assert "Bagel*" in names                            # escape removed
    cats = {r.item_category for r in data["ci"].collect()}
    assert cats == {"Breakfast", "Salads", "Bowls", "BBQ Plates", "Drip Coffee"}
    assert data["co"].count() == 3                      # identical option row removed


def test_local_time(data):
    r = data["ci"].where("lineitem_id = 'L1'").first()
    assert r.order_hour == 10                           # 15:00 UTC = 10:00 New York in January


def test_item_price_is_line_total(data):
    r = data["gold"]["fact_order_line"].where("lineitem_id = 'L1'").first()
    assert float(r.line_item_amount) == 11.98           # NOT 11.98 * 2
    assert float(r.unit_price) == 5.99
    assert float(r.gross_amount) == 12.98               # + $1 cheese


def test_discounts(data):
    o = data["gold"]["fact_order"].where("order_id = 'O4'").first()
    assert o.is_discounted and float(o.discount_amount) == 5.0
    assert float(o.gross_amount) == 20.5 and float(o.net_amount) == 15.5


def test_ltv_history(data):
    h = {(r.user_id, str(r.valid_from)): r for r in data["gold"]["fact_customer_ltv_history"].collect()}
    assert float(h[("U1", "2024-01-01")].cumulative_ltv) == 12.98
    assert str(h[("U1", "2024-01-01")].valid_to) == "2024-01-09"
    assert float(h[("U1", "2024-02-01")].cumulative_ltv) == 34.98
    assert str(h[("U1", "2024-02-01")].valid_to) == "9999-12-31"
    assert all(k[0] is not None for k in h)             # guests excluded


def test_snapshot(data):
    s = {r.user_id: r for r in data["gold"]["agg_customer_snapshot"].collect()}
    u1 = s["U1"]
    assert u1.lifetime_orders == 3 and float(u1.lifetime_value) == 34.98
    assert u1.days_since_last_order == 19 and u1.churn_status == "Active"
    assert u1.avg_days_between_orders == 15.5           # gaps 9 and 22
    assert u1.clv_tier == "High" and s["U2"].clv_tier == "Low"
    assert s["U2"].churn_status == "At Risk"            # 46 days
    assert u1.is_loyalty_member and not s["U2"].is_loyalty_member


def test_location_and_discount_tables(data):
    loc = {r.restaurant_id: r for r in data["gold"]["agg_location_performance"].collect()}
    assert loc["R2"].revenue_rank == 1                  # 12 + 15.5 > 12.98 + 10 + 2.5
    ba = data["gold"]["agg_discount_before_after"].collect()
    assert len(ba) == 1 and ba[0].user_id == "U2"


def test_holidays_match_source_2023():
    h = us_federal_holidays(2023)
    assert h[date(2023, 1, 2)] == "New Year's Day Observed"
    assert h[date(2023, 11, 23)] == "Thanksgiving Day"
    # the 12 holidays listed in the source date_dim.csv for 2023 are all reproduced, same names...
    src = {(1, 1): "New Year's Day", (1, 2): "New Year's Day Observed", (1, 16): "Martin Luther King Jr.",
           (2, 20): "Washington's Birthday", (5, 29): "Memorial Day", (6, 19): "Juneteenth", (7, 4): "Indep. Day",
           (9, 4): "Labor Day", (10, 9): "Columbus Day", (11, 11): "Veterans Day", (11, 23): "Thanksgiving Day",
           (12, 25): "Christmas"}
    for (m, d), name in src.items():
        assert h[date(2023, m, d)] == name
    # ...plus Veterans Day Observed (Fri 10 Nov 2023), which the source file is missing
    assert h[date(2023, 11, 10)] == "Veterans Day Observed"
