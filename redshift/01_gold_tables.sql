-- GOLD schema in Redshift Serverless. Generated from the gold Parquet schemas so the
-- column ORDER matches the files exactly (COPY ... FORMAT AS PARQUET maps columns by position).
-- Run once in the Redshift query editor v2 (or let the deploy workflow run it).

CREATE SCHEMA IF NOT EXISTS gold;

DROP TABLE IF EXISTS gold.agg_customer_snapshot;
CREATE TABLE gold.agg_customer_snapshot (
    user_id                      VARCHAR(512),
    first_order_date             DATE,
    last_order_date              DATE,
    lifetime_orders              BIGINT,
    lifetime_value               DECIMAL(12, 2),
    lifetime_gross               DECIMAL(12, 2),
    lifetime_discount            DECIMAL(12, 2),
    is_loyalty_member            BOOLEAN,
    locations_visited            BIGINT,
    frequency_n                  BIGINT,
    monetary_n                   DECIMAL(12, 2),
    spend_last_period            DECIMAL(12, 2),
    spend_prior_period           DECIMAL(12, 2),
    avg_days_between_orders      DOUBLE PRECISION,
    days_since_last_order        INTEGER,
    tenure_days                  INTEGER,
    avg_order_value              DECIMAL(12, 2),
    spend_change_pct             DECIMAL(19, 1),
    orders_per_year              DOUBLE PRECISION,
    projected_clv                DECIMAL(12, 2),
    clv_percentile               DOUBLE PRECISION,
    clv_tier                     VARCHAR(512),
    r_score                      INTEGER,
    f_score                      INTEGER,
    m_score                      INTEGER,
    rfm_score                    VARCHAR(512),
    rfm_segment                  VARCHAR(512),
    churn_status                 VARCHAR(512),
    is_at_risk                   BOOLEAN,
    as_of_date                   DATE
)
DISTKEY(user_id) SORTKEY(as_of_date);

DROP TABLE IF EXISTS gold.agg_discount_before_after;
CREATE TABLE gold.agg_discount_before_after (
    user_id                      VARCHAR(512),
    first_discount_date          DATE,
    orders_before                BIGINT,
    orders_after                 BIGINT,
    revenue_before               DECIMAL(12, 2),
    revenue_after                DECIMAL(12, 2),
    window_days                  INTEGER
)
DISTSTYLE AUTO;

DROP TABLE IF EXISTS gold.agg_discount_monthly;
CREATE TABLE gold.agg_discount_monthly (
    month_start_date             DATE,
    restaurant_id                VARCHAR(512),
    is_discounted                BOOLEAN,
    orders                       BIGINT,
    gross_revenue                DECIMAL(12, 2),
    discount_amount              DECIMAL(12, 2),
    net_revenue                  DECIMAL(12, 2),
    avg_order_value              DECIMAL(13, 2)
)
DISTSTYLE AUTO;

DROP TABLE IF EXISTS gold.agg_location_performance;
CREATE TABLE gold.agg_location_performance (
    restaurant_id                VARCHAR(512),
    net_revenue                  DECIMAL(12, 2),
    gross_revenue                DECIMAL(12, 2),
    orders                       BIGINT,
    avg_order_value              DECIMAL(13, 2),
    avg_items_per_order          DOUBLE PRECISION,
    active_days                  BIGINT,
    first_order_date             DATE,
    last_order_date              DATE,
    loyalty_order_pct            DOUBLE PRECISION,
    guest_order_pct              DOUBLE PRECISION,
    orders_per_active_day        DOUBLE PRECISION,
    orders_per_week              DOUBLE PRECISION,
    known_customers              BIGINT,
    customer_retention_pct       DOUBLE PRECISION,
    revenue_rank                 INTEGER,
    performance_band             VARCHAR(512)
)
DISTSTYLE AUTO;

DROP TABLE IF EXISTS gold.agg_loyalty_comparison;
CREATE TABLE gold.agg_loyalty_comparison (
    as_of_date                   DATE,
    is_loyalty_member            BOOLEAN,
    customers                    BIGINT,
    avg_clv                      DECIMAL(13, 2),
    median_clv                   DECIMAL(13, 2),
    avg_order_value              DECIMAL(13, 2),
    avg_orders_per_customer      DOUBLE PRECISION,
    repeat_rate_pct              DOUBLE PRECISION,
    at_risk_pct                  DOUBLE PRECISION,
    total_revenue                DECIMAL(12, 2)
)
DISTSTYLE AUTO;

DROP TABLE IF EXISTS gold.agg_sales_by_category;
CREATE TABLE gold.agg_sales_by_category (
    order_date                   DATE,
    restaurant_id                VARCHAR(512),
    item_category                VARCHAR(512),
    net_revenue                  DECIMAL(12, 2),
    units                        BIGINT,
    orders                       BIGINT
)
DISTSTYLE AUTO;

DROP TABLE IF EXISTS gold.agg_sales_by_daypart;
CREATE TABLE gold.agg_sales_by_daypart (
    order_date                   DATE,
    restaurant_id                VARCHAR(512),
    order_hour                   INTEGER,
    daypart                      VARCHAR(512),
    day_of_week                  VARCHAR(512),
    orders                       BIGINT,
    net_revenue                  DECIMAL(12, 2)
)
DISTSTYLE AUTO;

DROP TABLE IF EXISTS gold.agg_sales_by_location;
CREATE TABLE gold.agg_sales_by_location (
    period_start                 DATE,
    restaurant_id                VARCHAR(512),
    orders                       BIGINT,
    net_revenue                  DECIMAL(12, 2),
    gross_revenue                DECIMAL(12, 2),
    units                        BIGINT,
    unique_customers             BIGINT,
    grain                        VARCHAR(512)
)
DISTSTYLE AUTO;

DROP TABLE IF EXISTS gold.dim_date;
CREATE TABLE gold.dim_date (
    date_key                     INTEGER,
    calendar_date                DATE,
    year                         INTEGER,
    quarter                      INTEGER,
    month                        INTEGER,
    month_name                   VARCHAR(512),
    week_of_year                 INTEGER,
    week_start_date              DATE,
    month_start_date             DATE,
    day_of_week                  VARCHAR(512),
    is_weekend                   BOOLEAN,
    is_holiday                   BOOLEAN,
    holiday_name                 VARCHAR(512),
    season                       VARCHAR(512)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS gold.dim_item;
CREATE TABLE gold.dim_item (
    item_name                    VARCHAR(512),
    item_category                VARCHAR(512),
    typical_unit_price           DECIMAL(12, 2),
    item_key                     VARCHAR(512)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS gold.dim_restaurant;
CREATE TABLE gold.dim_restaurant (
    restaurant_id                VARCHAR(512),
    app_name                     VARCHAR(512),
    first_order_date             DATE,
    last_order_date              DATE,
    restaurant_label             VARCHAR(512)
)
DISTSTYLE ALL;

DROP TABLE IF EXISTS gold.fact_customer_ltv_history;
CREATE TABLE gold.fact_customer_ltv_history (
    user_id                      VARCHAR(512),
    valid_from                   DATE,
    valid_to                     DATE,
    day_revenue                  DECIMAL(12, 2),
    day_orders                   BIGINT,
    cumulative_ltv               DECIMAL(12, 2),
    cumulative_orders            BIGINT,
    first_order_date             DATE
)
DISTKEY(user_id) SORTKEY(valid_from);

DROP TABLE IF EXISTS gold.fact_order;
CREATE TABLE gold.fact_order (
    order_id                     VARCHAR(512),
    user_id                      VARCHAR(512),
    restaurant_id                VARCHAR(512),
    app_name                     VARCHAR(512),
    order_ts_utc                 TIMESTAMP,
    order_ts_local               TIMESTAMP,
    order_date                   DATE,
    date_key                     INTEGER,
    order_hour                   INTEGER,
    is_loyalty                   BOOLEAN,
    item_units                   BIGINT,
    line_count                   BIGINT,
    gross_amount                 DECIMAL(12, 2),
    discount_amount              DECIMAL(12, 2),
    net_amount                   DECIMAL(12, 2),
    is_guest                     BOOLEAN,
    is_discounted                BOOLEAN,
    daypart                      VARCHAR(512)
)
DISTKEY(user_id) SORTKEY(order_date);

DROP TABLE IF EXISTS gold.fact_order_line;
CREATE TABLE gold.fact_order_line (
    lineitem_id                  VARCHAR(512),
    order_id                     VARCHAR(512),
    user_id                      VARCHAR(512),
    restaurant_id                VARCHAR(512),
    app_name                     VARCHAR(512),
    date_key                     INTEGER,
    order_date                   DATE,
    order_ts_utc                 TIMESTAMP,
    order_ts_local               TIMESTAMP,
    order_hour                   INTEGER,
    is_loyalty                   BOOLEAN,
    is_guest                     BOOLEAN,
    item_key                     VARCHAR(512),
    item_category                VARCHAR(512),
    item_name                    VARCHAR(512),
    item_quantity                INTEGER,
    unit_price                   DECIMAL(12, 2),
    line_item_amount             DECIMAL(12, 2),
    option_upcharge              DECIMAL(12, 2),
    discount_amount              DECIMAL(12, 2),
    gross_amount                 DECIMAL(12, 2),
    net_amount                   DECIMAL(12, 2),
    option_count                 BIGINT
)
DISTKEY(order_id) SORTKEY(order_date);
