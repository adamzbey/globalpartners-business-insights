-- Views the dashboard (and analysts) query. Run after 01_gold_tables.sql.

-- PRIMARY GOAL: Customer Lifetime Value for every customer on every day.
-- fact_customer_ltv_history stores one row per change; this view expands it to
-- one row per customer per calendar day, from their first order to the latest data date.
CREATE OR REPLACE VIEW gold.v_customer_ltv_daily AS
SELECT h.user_id,
       d.calendar_date,
       h.cumulative_ltv,
       h.cumulative_orders,
       DATEDIFF(day, h.valid_from, d.calendar_date) AS days_since_last_order,
       CASE WHEN d.calendar_date = h.valid_from THEN h.day_revenue ELSE 0 END AS revenue_that_day
FROM gold.fact_customer_ltv_history h
JOIN gold.dim_date d
  ON d.calendar_date BETWEEN h.valid_from AND h.valid_to
WHERE d.calendar_date <= (SELECT MAX(order_date) FROM gold.fact_order)
WITH NO SCHEMA BINDING;

-- Latest customer snapshot (CLV tier, RFM segment, churn status)
CREATE OR REPLACE VIEW gold.v_customer_current AS
SELECT *
FROM gold.agg_customer_snapshot
WHERE as_of_date = (SELECT MAX(as_of_date) FROM gold.agg_customer_snapshot)
WITH NO SCHEMA BINDING;

-- How many customers sit in each tier/segment on each snapshot day (trend of the mix)
CREATE OR REPLACE VIEW gold.v_segment_trend AS
SELECT as_of_date, clv_tier, rfm_segment, churn_status,
       COUNT(*) AS customers, SUM(lifetime_value) AS lifetime_value
FROM gold.agg_customer_snapshot
GROUP BY 1, 2, 3, 4
WITH NO SCHEMA BINDING;

-- Read-only user for the Streamlit app (set the password, store it in Secrets Manager)
-- CREATE USER dashboard_reader PASSWORD 'ChangeMe_123';
-- GRANT USAGE ON SCHEMA gold TO dashboard_reader;
-- GRANT SELECT ON ALL TABLES IN SCHEMA gold TO dashboard_reader;
