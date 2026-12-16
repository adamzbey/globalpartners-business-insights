"""All business logic for the GlobalPartners insights pipeline, in PySpark.

Every function takes DataFrames in and returns DataFrames out, so the same code
runs in AWS Glue, on a laptop (local/run_local.py) and in the pytest suite.

Layers
  raw    : exact copy of the SQL Server tables (strings)       -> S3 /raw
  silver : typed, cleaned, de-duplicated                         -> S3 /silver
  gold   : star schema + metric tables the dashboard reads      -> S3 /gold -> Redshift
"""
from datetime import timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from gp_pipeline.holidays import holidays_between

DEFAULTS = {
    "business_timezone": "America/New_York",  # stores report in local time, source is UTC
    "exclude_app_name_like": "%DEVELOPMENT%",  # test traffic found in the source data
    "dedupe_identical_option_rows": True,
    "rfm_window_months": 12,
    "churn_at_risk_days": 45,
    "churn_churned_days": 90,
    "spend_change_period_days": 90,
    "clv_high_pct": 0.80,  # top 20%
    "clv_low_pct": 0.20,   # bottom 20%
    "expected_lifespan_years": 2,
    "discount_window_days": 30,
    # Fixes for messy category values found while profiling the source (see design doc)
    "category_fixes": {"Drip C": "Drip Coffee", "Kids": "Kid's", "Bowls0": "Bowls"},
}

MONEY = T.DecimalType(12, 2)


def cfg(conf, key):
    return (conf or {}).get(key, DEFAULTS[key])


# --------------------------------------------------------------------------------------
# SILVER: clean and type the source tables
# --------------------------------------------------------------------------------------
def _clean_str(c):
    # drop markdown-style escapes (e.g. "Bacon Egg & Cheese\*"), turn line breaks
    # inside a value into spaces, collapse repeated spaces, trim; empty -> NULL
    s = F.regexp_replace(F.col(c), r"\\", "")
    s = F.trim(F.regexp_replace(s, r"\s+", " "))
    return F.when(s == "", None).otherwise(s)


def standardize_category(col, fixes):
    """'BBQ Plateshttps://order.pxsweb.com/...' -> 'BBQ Plates'; 'Bowls0' -> 'Bowls'; map known variants."""
    c = F.regexp_replace(col, r"https?://.*$", "")
    c = F.trim(F.regexp_replace(c, r"\d+$", ""))
    expr = F.when(c == "", F.lit("Uncategorized"))
    for bad, good in fixes.items():
        expr = expr.when(c == bad, F.lit(good))
    return F.coalesce(expr.otherwise(c), F.lit("Uncategorized"))


def clean_order_items(raw: DataFrame, conf=None):
    """Returns (clean_df, quarantine_df)."""
    tz = cfg(conf, "business_timezone")
    df = raw.toDF(*[c.lower() for c in raw.columns])
    for c in ["app_name", "restaurant_id", "order_id", "user_id", "printed_card_number",
              "currency", "lineitem_id", "item_category", "item_name"]:
        df = df.withColumn(c, _clean_str(c))

    df = (df
          .withColumn("order_ts_utc", F.to_timestamp("creation_time_utc"))
          .withColumn("is_loyalty", F.upper(F.trim("is_loyalty")).isin("TRUE", "1", "T", "YES"))
          .withColumn("item_price", F.col("item_price").cast(MONEY))
          .withColumn("item_quantity", F.col("item_quantity").cast("int"))
          .withColumn("item_category_raw", F.col("item_category"))
          .withColumn("item_category", standardize_category(F.col("item_category"), cfg(conf, "category_fixes"))))

    bad = (F.col("order_id").isNull() | F.col("lineitem_id").isNull() | F.col("order_ts_utc").isNull()
           | F.col("item_price").isNull() | F.col("item_quantity").isNull()
           | (F.col("item_quantity") <= 0) | (F.col("item_price") < 0))
    reason = (F.when(F.col("order_id").isNull() | F.col("lineitem_id").isNull(), "missing_id")
               .when(F.col("order_ts_utc").isNull(), "bad_timestamp")
               .when(F.col("item_price").isNull() | (F.col("item_price") < 0), "bad_price")
               .otherwise("bad_quantity"))
    test_rows = F.col("app_name").like(cfg(conf, "exclude_app_name_like"))

    quarantine = (df.where(bad | test_rows)
                    .withColumn("dq_reason", F.when(test_rows, "test_app").otherwise(reason)))

    w = Window.partitionBy("lineitem_id").orderBy(F.col("order_ts_utc").desc())
    clean = (df.where(~bad & ~test_rows)
               .withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")
               .withColumn("order_ts_local", F.from_utc_timestamp("order_ts_utc", tz))
               .withColumn("order_date", F.to_date("order_ts_local"))
               .withColumn("order_hour", F.hour("order_ts_local"))
               # ITEM_PRICE in the source is already price x quantity (see the design doc,
               # data finding #1), so it IS the line amount. Unit price is derived.
               .withColumn("line_item_amount", F.col("item_price"))
               .withColumn("unit_price", (F.col("item_price") / F.col("item_quantity")).cast(MONEY))
               .withColumn("is_guest", F.col("user_id").isNull())
               .drop("creation_time_utc", "item_price"))
    return clean, quarantine


def clean_order_item_options(raw: DataFrame, conf=None):
    df = raw.toDF(*[c.lower() for c in raw.columns])
    for c in ["order_id", "lineitem_id", "option_group_name", "option_name"]:
        df = df.withColumn(c, _clean_str(c))
    df = (df.withColumn("option_price", F.col("option_price").cast(MONEY))
            .withColumn("option_quantity", F.col("option_quantity").cast("int")))
    bad = (F.col("lineitem_id").isNull() | F.col("option_price").isNull()
           | F.col("option_quantity").isNull() | (F.col("option_quantity") <= 0))
    quarantine = df.where(bad).withColumn("dq_reason", F.lit("bad_option_row"))
    clean = df.where(~bad)
    if cfg(conf, "dedupe_identical_option_rows"):
        clean = clean.dropDuplicates()
    clean = clean.withColumn("option_amount", (F.col("option_price") * F.col("option_quantity")).cast(MONEY))
    return clean, quarantine


def dq_summary(raw_items, clean_items, q_items, raw_opts, clean_opts, q_opts):
    """One-row-per-check data-quality table, written every run."""
    spark = clean_items.sparkSession
    rows = [
        ("order_items", "raw_rows", raw_items.count()),
        ("order_items", "clean_rows", clean_items.count()),
        ("order_items", "quarantined_rows", q_items.count()),
        ("order_items", "guest_rows_null_user_id", clean_items.where("is_guest").count()),
        ("order_items", "zero_price_rows", clean_items.where("line_item_amount = 0").count()),
        ("order_item_options", "raw_rows", raw_opts.count()),
        ("order_item_options", "clean_rows", clean_opts.count()),
        ("order_item_options", "quarantined_rows", q_opts.count()),
        ("order_item_options", "negative_price_rows", clean_opts.where("option_price < 0").count()),
        ("order_item_options", "orphan_rows_no_parent_item",
         clean_opts.join(clean_items.select("lineitem_id"), "lineitem_id", "left_anti").count()),
    ]
    for r in q_items.groupBy("dq_reason").count().collect():
        rows.append(("order_items", "quarantine_" + r["dq_reason"], r["count"]))
    return spark.createDataFrame(rows, "table_name string, check_name string, value long")


# --------------------------------------------------------------------------------------
# GOLD: dimensions
# --------------------------------------------------------------------------------------
def build_dim_date(spark: SparkSession, start, end):
    """Calendar from start to end with US federal holidays and seasons."""
    hol = holidays_between(start, end)
    days = (end - start).days + 1
    rows = []
    for i in range(days):
        d = start + timedelta(days=i)
        rows.append((d, hol.get(d)))
    df = spark.createDataFrame(rows, "calendar_date date, holiday_name string").withColumnRenamed("calendar_date", "date")
    season = (F.when(F.month("date").isin(12, 1, 2), "Winter")
               .when(F.month("date").isin(3, 4, 5), "Spring")
               .when(F.month("date").isin(6, 7, 8), "Summer").otherwise("Fall"))
    return (df.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("date").alias("calendar_date"),
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.weekofyear("date").alias("week_of_year"),
        F.date_trunc("week", "date").cast("date").alias("week_start_date"),
        F.trunc("date", "month").alias("month_start_date"),
        F.date_format("date", "EEEE").alias("day_of_week"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        F.col("holiday_name").isNotNull().alias("is_holiday"),
        "holiday_name",
        season.alias("season")))


def build_dim_restaurant(items: DataFrame):
    # Source has no location names/addresses; restaurant_id is the location key.
    return (items.groupBy("restaurant_id")
                 .agg(F.first("app_name").alias("app_name"),
                      F.min("order_date").alias("first_order_date"),
                      F.max("order_date").alias("last_order_date"))
                 .withColumn("restaurant_label", F.concat(F.lit("Store "), F.substring("restaurant_id", -6, 6))))


def build_dim_item(items: DataFrame):
    return (items.groupBy("item_name", "item_category")
                 .agg(F.percentile_approx("unit_price", 0.5).alias("typical_unit_price"))
                 .withColumn("item_key", F.sha2(F.concat_ws("|", "item_category", "item_name"), 256).substr(1, 16)))


# --------------------------------------------------------------------------------------
# GOLD: facts
# --------------------------------------------------------------------------------------
def build_fact_order_line(items: DataFrame, options: DataFrame):
    opt = (options.groupBy("lineitem_id").agg(
        F.sum(F.when(F.col("option_amount") > 0, F.col("option_amount")).otherwise(0)).alias("option_upcharge"),
        F.sum(F.when(F.col("option_amount") < 0, -F.col("option_amount")).otherwise(0)).alias("discount_amount"),
        F.count("*").alias("option_count")))
    z = F.lit(0).cast(MONEY)
    return (items.join(opt, "lineitem_id", "left")
            .withColumn("option_upcharge", F.coalesce(F.col("option_upcharge").cast(MONEY), z))
            .withColumn("discount_amount", F.coalesce(F.col("discount_amount").cast(MONEY), z))
            .withColumn("option_count", F.coalesce("option_count", F.lit(0)))
            .withColumn("gross_amount", (F.col("line_item_amount") + F.col("option_upcharge")).cast(MONEY))
            .withColumn("net_amount", (F.col("gross_amount") - F.col("discount_amount")).cast(MONEY))
            .withColumn("date_key", F.date_format("order_date", "yyyyMMdd").cast("int"))
            .withColumn("item_key", F.sha2(F.concat_ws("|", "item_category", "item_name"), 256).substr(1, 16))
            .select("lineitem_id", "order_id", "user_id", "restaurant_id", "app_name", "date_key",
                    "order_date", "order_ts_utc", "order_ts_local", "order_hour", "is_loyalty", "is_guest",
                    "item_key", "item_category", "item_name", "item_quantity", "unit_price",
                    "line_item_amount", "option_upcharge", "discount_amount", "gross_amount",
                    "net_amount", "option_count"))


def build_fact_order(lines: DataFrame):
    return (lines.groupBy("order_id").agg(
                F.first("user_id", ignorenulls=True).alias("user_id"),
                F.first("restaurant_id").alias("restaurant_id"),
                F.first("app_name").alias("app_name"),
                F.min("order_ts_utc").alias("order_ts_utc"),
                F.min("order_ts_local").alias("order_ts_local"),
                F.min("order_date").alias("order_date"),
                F.min("date_key").alias("date_key"),
                F.min("order_hour").alias("order_hour"),
                F.max(F.col("is_loyalty").cast("int")).cast("boolean").alias("is_loyalty"),
                F.sum("item_quantity").alias("item_units"),
                F.count("*").alias("line_count"),
                F.sum("gross_amount").cast(MONEY).alias("gross_amount"),
                F.sum("discount_amount").cast(MONEY).alias("discount_amount"),
                F.sum("net_amount").cast(MONEY).alias("net_amount"))
            .withColumn("is_guest", F.col("user_id").isNull())
            .withColumn("is_discounted", F.col("discount_amount") > 0)
            .withColumn("daypart", F.when(F.col("order_hour") < 11, "Breakfast (before 11)")
                                    .when(F.col("order_hour") < 15, "Lunch (11-3)")
                                    .when(F.col("order_hour") < 18, "Afternoon (3-6)")
                                    .otherwise("Evening (after 6)")))


# --------------------------------------------------------------------------------------
# GOLD: customer lifetime value (PRIMARY GOAL)
# --------------------------------------------------------------------------------------
def build_customer_ltv_history(orders: DataFrame):
    """How LTV evolves daily for each customer.

    One row per customer per day on which their LTV CHANGED (i.e. they ordered).
    valid_from/valid_to say which days the values hold for, so ANY day's LTV is:
        ... WHERE d.date BETWEEN h.valid_from AND h.valid_to
    This keeps the table small (no 1,000+ empty days per customer) while still
    answering "what was this customer's LTV on day X" exactly. The Redshift view
    gold.v_customer_ltv_daily expands it to one row per customer per calendar day.
    """
    daily = (orders.where("user_id IS NOT NULL")
                   .groupBy("user_id", "order_date")
                   .agg(F.sum("net_amount").alias("day_revenue"), F.count("*").alias("day_orders")))
    w = Window.partitionBy("user_id").orderBy("order_date")
    wc = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    return (daily
            .withColumn("cumulative_ltv", F.sum("day_revenue").over(wc).cast(MONEY))
            .withColumn("cumulative_orders", F.sum("day_orders").over(wc))
            .withColumn("first_order_date", F.min("order_date").over(wc))
            .withColumn("valid_from", F.col("order_date"))
            .withColumn("valid_to", F.coalesce(F.date_sub(F.lead("order_date").over(w), 1),
                                               F.to_date(F.lit("9999-12-31"))))
            .withColumn("day_revenue", F.col("day_revenue").cast(MONEY))
            .select("user_id", "valid_from", "valid_to", "day_revenue", "day_orders",
                    "cumulative_ltv", "cumulative_orders", "first_order_date"))


def _pct_score(col, ascending=True):
    """1-5 score from percent_rank; ties get the same score (ntile would split them)."""
    w = Window.orderBy(F.col(col).asc() if ascending else F.col(col).desc())
    return F.least(F.lit(5), F.floor(F.percent_rank().over(w) * 5) + 1).cast("int")


def build_customer_snapshot(orders: DataFrame, as_of_date, conf=None):
    """One row per customer AS OF a date: CLV, CLV tier, RFM, segment, churn indicators.

    Run daily with as_of_date = run date and append, so tiers and segments are
    tracked over time (gold.agg_customer_snapshot, partitioned by as_of_date).
    """
    n_months = cfg(conf, "rfm_window_months")
    p = cfg(conf, "spend_change_period_days")
    at_risk, churned = cfg(conf, "churn_at_risk_days"), cfg(conf, "churn_churned_days")
    asof = F.to_date(F.lit(str(as_of_date)))
    o = (orders.where("user_id IS NOT NULL").where(F.col("order_date") <= asof)
               .withColumn("age_days", F.datediff(asof, "order_date")))

    w = Window.partitionBy("user_id").orderBy("order_date", "order_ts_utc")
    gaps = (o.withColumn("gap", F.datediff("order_date", F.lag("order_date").over(w)))
             .groupBy("user_id").agg(F.avg("gap").alias("avg_days_between_orders")))

    window_start = F.add_months(asof, -n_months)
    base = (o.groupBy("user_id").agg(
        F.min("order_date").alias("first_order_date"),
        F.max("order_date").alias("last_order_date"),
        F.count("*").alias("lifetime_orders"),
        F.sum("net_amount").cast(MONEY).alias("lifetime_value"),
        F.sum("gross_amount").cast(MONEY).alias("lifetime_gross"),
        F.sum("discount_amount").cast(MONEY).alias("lifetime_discount"),
        F.max(F.col("is_loyalty").cast("int")).cast("boolean").alias("is_loyalty_member"),
        F.countDistinct("restaurant_id").alias("locations_visited"),
        F.sum(F.when(F.col("order_date") > window_start, 1).otherwise(0)).alias("frequency_n"),
        F.sum(F.when(F.col("order_date") > window_start, F.col("net_amount")).otherwise(0)).cast(MONEY).alias("monetary_n"),
        F.sum(F.when(F.col("age_days") < p, F.col("net_amount")).otherwise(0)).cast(MONEY).alias("spend_last_period"),
        F.sum(F.when((F.col("age_days") >= p) & (F.col("age_days") < 2 * p), F.col("net_amount")).otherwise(0)).cast(MONEY).alias("spend_prior_period"),
    )).join(gaps, "user_id", "left")

    s = (base
         .withColumn("as_of_date", asof)
         .withColumn("days_since_last_order", F.datediff(asof, "last_order_date"))
         .withColumn("tenure_days", F.datediff(asof, "first_order_date"))
         .withColumn("avg_order_value", (F.col("lifetime_value") / F.col("lifetime_orders")).cast(MONEY))
         .withColumn("avg_days_between_orders", F.round("avg_days_between_orders", 1))
         .withColumn("spend_change_pct", F.when(F.col("spend_prior_period") > 0, F.round(
             (F.col("spend_last_period") - F.col("spend_prior_period")) / F.col("spend_prior_period") * 100, 1)))
         # Simple, explainable forward estimate (secondary to the historical CLV above)
         .withColumn("orders_per_year", F.col("lifetime_orders") / F.greatest(F.col("tenure_days"), F.lit(30)) * 365)
         .withColumn("projected_clv", (F.col("avg_order_value") * F.col("orders_per_year")
                                       * F.lit(cfg(conf, "expected_lifespan_years"))).cast(MONEY))
         .withColumn("orders_per_year", F.round("orders_per_year", 2)))

    # CLV tier: top 20% High, bottom 20% Low, middle 60% Medium
    s = s.withColumn("clv_percentile", F.round(F.percent_rank().over(Window.orderBy("lifetime_value")), 4))
    s = s.withColumn("clv_tier", F.when(F.col("clv_percentile") >= cfg(conf, "clv_high_pct"), "High")
                                  .when(F.col("clv_percentile") < cfg(conf, "clv_low_pct"), "Low")
                                  .otherwise("Medium"))
    # RFM: 5 = best. Recency: fewer days since last order is better.
    s = (s.withColumn("r_score", _pct_score("days_since_last_order", ascending=False))
          .withColumn("f_score", _pct_score("frequency_n"))
          .withColumn("m_score", _pct_score("monetary_n"))
          .withColumn("rfm_score", F.concat_ws("", "r_score", "f_score", "m_score")))
    R, Fq, M = F.col("r_score"), F.col("f_score"), F.col("m_score")
    s = s.withColumn("rfm_segment",
                     F.when((R >= 4) & (Fq >= 4) & (M >= 4), "VIP")
                      .when((R >= 4) & (Fq <= 2), "New Customer")
                      .when((R <= 2) & (Fq <= 2), "Churn Risk")
                      .when((R <= 2) & (M >= 4), "Can't Lose (lapsing high spender)")
                      .when((Fq >= 3) & (R >= 3), "Loyal Regular")
                      .otherwise("Needs Attention"))
    d = F.col("days_since_last_order")
    s = s.withColumn("churn_status", F.when(d > churned, "Churned").when(d > at_risk, "At Risk").otherwise("Active"))
    s = s.withColumn("is_at_risk", d > at_risk)
    return s


# --------------------------------------------------------------------------------------
# GOLD: secondary metric tables
# --------------------------------------------------------------------------------------
def build_sales_trends(orders: DataFrame, lines: DataFrame, dim_date: DataFrame):
    """Daily / weekly / monthly revenue by location, and daily revenue by category + daypart."""
    dd = dim_date.select("calendar_date", "week_start_date", "month_start_date", "is_holiday", "holiday_name", "is_weekend")
    o = orders.join(dd, orders.order_date == dd.calendar_date, "left").drop("calendar_date")

    def agg(df, period_col, grain):
        return (df.groupBy(F.col(period_col).alias("period_start"), "restaurant_id")
                  .agg(F.count("*").alias("orders"),
                       F.sum("net_amount").cast(MONEY).alias("net_revenue"),
                       F.sum("gross_amount").cast(MONEY).alias("gross_revenue"),
                       F.sum("item_units").alias("units"),
                       F.countDistinct("user_id").alias("unique_customers"))
                  .withColumn("grain", F.lit(grain)))

    by_location = (agg(o, "order_date", "day").unionByName(agg(o, "week_start_date", "week"))
                   .unionByName(agg(o, "month_start_date", "month")))

    by_category = (lines.groupBy("order_date", "restaurant_id", "item_category")
                        .agg(F.sum("net_amount").cast(MONEY).alias("net_revenue"),
                             F.sum("item_quantity").alias("units"),
                             F.countDistinct("order_id").alias("orders")))

    by_daypart = (o.groupBy("order_date", "restaurant_id", "order_hour", "daypart",
                            F.date_format("order_date", "EEEE").alias("day_of_week"))
                   .agg(F.count("*").alias("orders"), F.sum("net_amount").cast(MONEY).alias("net_revenue")))
    return by_location, by_category, by_daypart


def build_loyalty_comparison(snapshot: DataFrame):
    return (snapshot.groupBy("as_of_date", "is_loyalty_member").agg(
                F.count("*").alias("customers"),
                F.round(F.avg("lifetime_value"), 2).alias("avg_clv"),
                F.round(F.expr("percentile_approx(lifetime_value, 0.5)"), 2).alias("median_clv"),
                F.round(F.avg("avg_order_value"), 2).alias("avg_order_value"),
                F.round(F.avg("lifetime_orders"), 2).alias("avg_orders_per_customer"),
                F.round(F.avg(F.when(F.col("lifetime_orders") >= 2, 1).otherwise(0)) * 100, 1).alias("repeat_rate_pct"),
                F.round(F.avg(F.col("is_at_risk").cast("int")) * 100, 1).alias("at_risk_pct"),
                F.sum("lifetime_value").cast(MONEY).alias("total_revenue")))


def build_location_performance(orders: DataFrame):
    cust = (orders.where("user_id IS NOT NULL").groupBy("restaurant_id", "user_id").count()
                  .groupBy("restaurant_id").agg(
                      F.count("*").alias("known_customers"),
                      F.round(F.avg(F.when(F.col("count") >= 2, 1).otherwise(0)) * 100, 1).alias("customer_retention_pct")))
    perf = (orders.groupBy("restaurant_id").agg(
                F.sum("net_amount").cast(MONEY).alias("net_revenue"),
                F.sum("gross_amount").cast(MONEY).alias("gross_revenue"),
                F.count("*").alias("orders"),
                F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
                F.round(F.avg("item_units"), 2).alias("avg_items_per_order"),
                F.countDistinct("order_date").alias("active_days"),
                F.min("order_date").alias("first_order_date"),
                F.max("order_date").alias("last_order_date"),
                F.round(F.avg(F.col("is_loyalty").cast("int")) * 100, 1).alias("loyalty_order_pct"),
                F.round(F.avg(F.col("is_guest").cast("int")) * 100, 1).alias("guest_order_pct"))
            .withColumn("orders_per_active_day", F.round(F.col("orders") / F.col("active_days"), 2))
            .withColumn("orders_per_week", F.round(F.col("orders") / F.greatest(F.lit(1.0),
                        (F.datediff("last_order_date", "first_order_date") + 1) / 7.0), 2))
            .join(cust, "restaurant_id", "left"))
    return (perf.withColumn("revenue_rank", F.dense_rank().over(Window.orderBy(F.col("net_revenue").desc())))
                .withColumn("performance_band", F.when(F.percent_rank().over(Window.orderBy(F.col("net_revenue").desc())) < 0.25, "Top 25%")
                                                .when(F.percent_rank().over(Window.orderBy(F.col("net_revenue").desc())) >= 0.75, "Bottom 25%")
                                                .otherwise("Middle")))


def build_discount_effectiveness(orders: DataFrame, conf=None):
    """(1) monthly discounted vs full-price; (2) customer order counts before/after first discount."""
    monthly = (orders.groupBy(F.trunc("order_date", "month").alias("month_start_date"), "restaurant_id", "is_discounted")
                     .agg(F.count("*").alias("orders"),
                          F.sum("gross_amount").cast(MONEY).alias("gross_revenue"),
                          F.sum("discount_amount").cast(MONEY).alias("discount_amount"),
                          F.sum("net_amount").cast(MONEY).alias("net_revenue"),
                          F.round(F.avg("net_amount"), 2).alias("avg_order_value")))

    win = cfg(conf, "discount_window_days")
    known = orders.where("user_id IS NOT NULL")
    first_disc = known.where("is_discounted").groupBy("user_id").agg(F.min("order_date").alias("first_discount_date"))
    j = known.join(first_disc, "user_id")
    rel = F.datediff("order_date", "first_discount_date")
    before_after = (j.groupBy("user_id", "first_discount_date").agg(
        F.sum(F.when((rel < 0) & (rel >= -win), 1).otherwise(0)).alias("orders_before"),
        F.sum(F.when((rel > 0) & (rel <= win), 1).otherwise(0)).alias("orders_after"),
        F.sum(F.when((rel < 0) & (rel >= -win), F.col("net_amount")).otherwise(0)).cast(MONEY).alias("revenue_before"),
        F.sum(F.when((rel > 0) & (rel <= win), F.col("net_amount")).otherwise(0)).cast(MONEY).alias("revenue_after"))
        .withColumn("window_days", F.lit(win)))
    return monthly, before_after


# --------------------------------------------------------------------------------------
# Orchestration helper: run silver -> gold in one call (used by Glue job 3 and local runner)
# --------------------------------------------------------------------------------------
def build_gold(spark, items, options, as_of_date, conf=None):
    from datetime import date
    lines = build_fact_order_line(items, options)
    orders = build_fact_order(lines)
    mn = orders.agg(F.min("order_date")).first()[0] or as_of_date
    mx = max(orders.agg(F.max("order_date")).first()[0] or as_of_date, as_of_date)
    dim_date = build_dim_date(spark, date(mn.year, 1, 1), date(mx.year + 1, 12, 31))
    snapshot = build_customer_snapshot(orders, as_of_date, conf)
    sales_loc, sales_cat, sales_daypart = build_sales_trends(orders, lines, dim_date)
    disc_monthly, disc_before_after = build_discount_effectiveness(orders, conf)
    return {
        "dim_date": dim_date,
        "dim_restaurant": build_dim_restaurant(items),
        "dim_item": build_dim_item(items),
        "fact_order_line": lines,
        "fact_order": orders,
        "fact_customer_ltv_history": build_customer_ltv_history(orders),
        "agg_customer_snapshot": snapshot,
        "agg_sales_by_location": sales_loc,
        "agg_sales_by_category": sales_cat,
        "agg_sales_by_daypart": sales_daypart,
        "agg_loyalty_comparison": build_loyalty_comparison(snapshot),
        "agg_location_performance": build_location_performance(orders),
        "agg_discount_monthly": disc_monthly,
        "agg_discount_before_after": disc_before_after,
    }
