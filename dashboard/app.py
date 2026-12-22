"""GlobalPartners Business Insights dashboard (Streamlit).

Local (reads local/output/gold Parquet from run_local.py):
    DATA_SOURCE=local streamlit run dashboard/app.py
AWS (reads Redshift Serverless through the Redshift Data API: IAM auth, no passwords, no VPC wiring):
    DATA_SOURCE=redshift REDSHIFT_WORKGROUP=gp-insights REDSHIFT_DATABASE=dev streamlit run dashboard/app.py
"""
import os
import time

import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(page_title="GlobalPartners Insights", page_icon="📊", layout="wide")
SRC = os.getenv("DATA_SOURCE", "local")
GOLD = os.getenv("GOLD_PATH", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "local", "output", "gold"))
TIER_COLORS = {"High": "#1b7f5b", "Medium": "#e0a526", "Low": "#c8553d"}
CHURN_COLORS = {"Active": "#1b7f5b", "At Risk": "#e0a526", "Churned": "#c8553d"}


# ------------------------------------------------------------------ data access
def _redshift_query(sql):
    import boto3
    rd = boto3.client("redshift-data")
    sid = rd.execute_statement(WorkgroupName=os.environ["REDSHIFT_WORKGROUP"],
                               Database=os.getenv("REDSHIFT_DATABASE", "dev"), Sql=sql)["Id"]
    while (d := rd.describe_statement(Id=sid))["Status"] not in ("FINISHED", "FAILED", "ABORTED"):
        time.sleep(0.5)
    if d["Status"] != "FINISHED":
        raise RuntimeError(d.get("Error"))
    cols, rows, token = None, [], None
    while True:
        kw = {"Id": sid, **({"NextToken": token} if token else {})}
        r = rd.get_statement_result(**kw)
        cols = cols or [c["name"] for c in r["ColumnMetadata"]]
        rows += [[None if v.get("isNull") else next(iter(v.values())) for v in rec] for rec in r["Records"]]
        token = r.get("NextToken")
        if not token:
            break
    df = pd.DataFrame(rows, columns=cols)
    for c in df.columns:  # Data API returns DECIMAL columns as strings
        if not pd.api.types.is_numeric_dtype(df[c]) and not c.endswith(("_id", "_date", "_name", "_label", "_key")):
            num = pd.to_numeric(df[c], errors="coerce")
            if num.notna().sum() == df[c].notna().sum():
                df[c] = num
    return df


@st.cache_data(ttl=3600, show_spinner="Loading data...")
def load(table, where=""):
    if SRC == "local":
        return pd.read_parquet(os.path.join(GOLD, table))
    return _redshift_query(f"SELECT * FROM gold.{table} {where}")


def money(x):
    return f"${x:,.0f}" if abs(x) >= 1000 else f"${x:,.2f}"


def short_id(user_id):
    """Customer IDs are shown shortened on screen; the CSV exports keep the full ID."""
    return f"…{user_id[-6:]}"


def mask_ids(df):
    return df.assign(user_id=df.user_id.map(short_id)).rename(columns={"user_id": "customer"})


st.sidebar.title("GlobalPartners")
if st.sidebar.button("Refresh data", help="Data is cached for an hour; click after a new pipeline run"):
    st.cache_data.clear()
labels = load("dim_restaurant").set_index("restaurant_id")["restaurant_label"].to_dict()
snap_all = load("agg_customer_snapshot")
snap_all["as_of_date"] = pd.to_datetime(snap_all["as_of_date"])
snap_dates = sorted(snap_all["as_of_date"].dt.date.unique(), reverse=True)
as_of = pd.Timestamp(st.sidebar.selectbox("Customer snapshot as of", snap_dates, index=0,
                                          help="CLV, segments and churn are re-scored every day; pick any past day"))
snap = snap_all[snap_all["as_of_date"] == as_of].copy()
orders = load("fact_order")
orders["order_date"] = pd.to_datetime(orders["order_date"])
orders["location"] = orders["restaurant_id"].map(labels)

# ------------------------------------------------------------------ sidebar
st.sidebar.caption(f"Source: {SRC}")
page = st.sidebar.radio("Dashboard", [
    "Customer Lifetime Value", "Customer Segmentation", "Churn Risk Indicators",
    "Sales Trends & Seasonality", "Loyalty Program Impact", "Location Performance",
    "Pricing & Discount Effectiveness"])
locs = st.sidebar.multiselect("Locations", sorted(labels.values()), placeholder="All locations")
dmin, dmax = orders["order_date"].min().date(), orders["order_date"].max().date()
drange = st.sidebar.date_input("Order date range (sales pages)", (dmin, dmax), min_value=dmin, max_value=dmax)
if isinstance(drange, tuple) and len(drange) == 2:
    d0, d1 = pd.Timestamp(drange[0]), pd.Timestamp(drange[1])
else:
    d0, d1 = pd.Timestamp(dmin), pd.Timestamp(dmax)
o = orders[(orders.order_date >= d0) & (orders.order_date <= d1)]
if locs:
    o = o[o.location.isin(locs)]

# ================================================================== pages
if page == "Customer Lifetime Value":
    st.title("Customer Lifetime Value (CLV)")
    st.caption("CLV = total net revenue a known customer has generated to date (item + add-ons − discounts). "
               "Recalculated every day; tiers: top 20% High, middle 60% Medium, bottom 20% Low.")
    c = st.columns(4)
    c[0].metric("Known customers", f"{len(snap):,}")
    c[1].metric("Average CLV", money(snap.lifetime_value.astype(float).mean()))
    c[2].metric("Median CLV", money(snap.lifetime_value.astype(float).median()))
    top = snap[snap.clv_tier == "High"].lifetime_value.astype(float).sum() / max(1, snap.lifetime_value.astype(float).sum())
    c[3].metric("Revenue from High-CLV customers", f"{top:.0%}")

    left, right = st.columns(2)
    tiers = snap.groupby("clv_tier").agg(customers=("user_id", "count"), revenue=("lifetime_value", lambda s: s.astype(float).sum())).reset_index()
    left.plotly_chart(px.bar(tiers, x="clv_tier", y="customers", color="clv_tier", color_discrete_map=TIER_COLORS,
                          category_orders={"clv_tier": ["High", "Medium", "Low"]}, title="Customers per CLV tier"), width="stretch")
    right.plotly_chart(px.pie(tiers, names="clv_tier", values="revenue", color="clv_tier", color_discrete_map=TIER_COLORS,
                          title="Share of lifetime revenue by tier", hole=0.5), width="stretch")

    st.subheader("How CLV evolves day by day")
    hist = load("fact_customer_ltv_history")
    hist["valid_from"] = pd.to_datetime(hist["valid_from"])
    top_users = snap.sort_values("lifetime_value", ascending=False).user_id.head(200).tolist()
    picks = st.multiselect("Customers (top 200 by CLV listed; type to search)", top_users, default=top_users[:3],
                           format_func=short_id)
    if picks:
        rows = []
        for u in picks:
            h = hist[hist.user_id == u].sort_values("valid_from")
            days = pd.date_range(h.valid_from.min(), as_of, freq="D")
            s = h.set_index("valid_from")["cumulative_ltv"].astype(float).reindex(days).ffill()
            rows.append(pd.DataFrame({"date": days, "CLV": s.values, "customer": short_id(u)}))
        st.plotly_chart(px.line(pd.concat(rows), x="date", y="CLV", color="customer", line_shape="hv",
                                title="Daily CLV per customer (step = an order)"), width="stretch")
    tot = hist.groupby("valid_from")["day_revenue"].sum().astype(float).cumsum().reset_index()
    st.plotly_chart(px.area(tot, x="valid_from", y="day_revenue", title="Total customer lifetime value, all known customers",
                            labels={"valid_from": "date", "day_revenue": "cumulative CLV"}), width="stretch")
    with st.expander("Top 25 customers"):
        st.dataframe(mask_ids(snap.sort_values("lifetime_value", ascending=False).head(25))[
            ["customer", "lifetime_value", "projected_clv", "lifetime_orders", "avg_order_value", "first_order_date",
             "last_order_date", "clv_tier", "rfm_segment", "is_loyalty_member"]], width="stretch")

elif page == "Customer Segmentation":
    st.title("Customer Segmentation (RFM)")
    st.caption("Q: What segments emerge by spend, frequency, recency and loyalty? Scores 1-5 (5 = best) over the last 12 months.")
    seg = snap.groupby(["rfm_segment", "is_loyalty_member"]).agg(
        customers=("user_id", "count"), avg_clv=("lifetime_value", lambda s: s.astype(float).mean())).reset_index()
    seg["loyalty"] = seg.is_loyalty_member.map({True: "Loyalty member", False: "Non-member"})
    left, right = st.columns(2)
    left.plotly_chart(px.bar(seg, x="rfm_segment", y="customers", color="loyalty", barmode="group",
                          title="Customers per segment"), width="stretch")
    right.plotly_chart(px.bar(seg, x="rfm_segment", y="avg_clv", color="loyalty", barmode="group",
                          title="Average CLV per segment"), width="stretch")
    grid = snap.groupby(["r_score", "f_score"]).size().reset_index(name="customers")
    st.plotly_chart(px.density_heatmap(grid, x="r_score", y="f_score", z="customers", text_auto=True,
                                       title="Recency × Frequency grid (top-right = best)", color_continuous_scale="Teal"),
                    width="stretch")
    pick = st.selectbox("Export a segment for a campaign", sorted(snap.rfm_segment.unique()))
    out = snap[snap.rfm_segment == pick][["user_id", "rfm_score", "lifetime_value", "days_since_last_order", "is_loyalty_member"]]
    st.download_button(f"Download {len(out):,} '{pick}' customers (CSV)", out.to_csv(index=False), f"segment_{pick}.csv")

elif page == "Churn Risk Indicators":
    st.title("Churn Risk Indicators")
    th = st.slider("At-risk threshold (days since last order)", 15, 120, 45)
    snap["status"] = pd.cut(snap.days_since_last_order, [-1, th, max(th, 90), 10**6], labels=["Active", "At Risk", "Churned"])
    c = st.columns(4)
    c[0].metric("Active", f"{(snap.status == 'Active').sum():,}")
    c[1].metric("At risk", f"{(snap.status == 'At Risk').sum():,}")
    c[2].metric("Churned (>90 days)", f"{(snap.status == 'Churned').sum():,}")
    c[3].metric("At-risk CLV at stake", money(snap[snap.status == "At Risk"].lifetime_value.astype(float).sum()))
    left, right = st.columns(2)
    left.plotly_chart(px.histogram(snap, x="days_since_last_order", color="status", nbins=60, color_discrete_map=CHURN_COLORS,
                                title="Days since last order"), width="stretch")
    rep = snap[snap.lifetime_orders >= 2]
    right.plotly_chart(px.box(rep, x="status", y="avg_days_between_orders", color="status", color_discrete_map=CHURN_COLORS,
                          title="Average gap between orders (repeat customers)"), width="stretch")
    st.subheader("Re-engagement list: at-risk customers, highest value first")
    alert = snap[(snap.status == "At Risk")].sort_values("lifetime_value", ascending=False)
    st.dataframe(mask_ids(alert)[["customer", "days_since_last_order", "avg_days_between_orders", "spend_change_pct",
                        "lifetime_value", "lifetime_orders", "clv_tier", "is_loyalty_member"]].head(200), width="stretch")
    st.download_button("Download at-risk list (CSV)", alert.to_csv(index=False), "at_risk_customers.csv")

elif page == "Sales Trends & Seasonality":
    st.title("Sales Trends & Seasonality")
    grain = st.radio("Grain", ["Day", "Week", "Month"], index=2, horizontal=True)
    rule = {"Day": "D", "Week": "W-MON", "Month": "MS"}[grain]
    ts = o.set_index("order_date").resample(rule).agg(revenue=("net_amount", lambda s: s.astype(float).sum()),
                                                       orders=("order_id", "count")).reset_index()
    c = st.columns(3)
    c[0].metric("Net revenue", money(o.net_amount.astype(float).sum()))
    c[1].metric("Orders", f"{len(o):,}")
    c[2].metric("Average order value", money(o.net_amount.astype(float).mean() if len(o) else 0))
    st.plotly_chart(px.line(ts, x="order_date", y="revenue", markers=grain != "Day", title=f"Net revenue by {grain.lower()}"),
                    width="stretch")
    dd = load("dim_date")
    dd["calendar_date"] = pd.to_datetime(dd["calendar_date"])
    daily = o.groupby("order_date").net_amount.sum().astype(float).reset_index().merge(dd, left_on="order_date", right_on="calendar_date")
    left, right = st.columns(2)
    hol = daily.groupby(daily.is_holiday.map({True: "Holiday", False: "Normal day"})).net_amount.mean().reset_index()
    left.plotly_chart(px.bar(hol, x="is_holiday", y="net_amount", title="Average daily revenue: holidays vs normal days",
                          labels={"is_holiday": "", "net_amount": "avg daily revenue"}), width="stretch")
    sea = daily.groupby(["season", "day_of_week"]).net_amount.mean().reset_index()
    right.plotly_chart(px.density_heatmap(sea, x="day_of_week", y="season", z="net_amount", histfunc="avg", color_continuous_scale="Teal",
                                      category_orders={"day_of_week": ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]},
                                      title="Avg daily revenue: season × weekday"), width="stretch")
    cat = load("agg_sales_by_category")
    cat["order_date"] = pd.to_datetime(cat["order_date"])
    cat = cat[(cat.order_date >= d0) & (cat.order_date <= d1)]
    if locs:
        cat = cat[cat.restaurant_id.map(labels).isin(locs)]
    top_cats = cat.groupby("item_category").net_revenue.sum().astype(float).nlargest(8).index
    cm = cat[cat.item_category.isin(top_cats)].set_index("order_date").groupby("item_category").resample("MS").net_revenue.sum().astype(float).reset_index()
    st.plotly_chart(px.area(cm, x="order_date", y="net_revenue", color="item_category", title="Monthly revenue by menu category (top 8)"),
                    width="stretch")
    hp = o.groupby(["daypart"]).agg(orders=("order_id", "count")).reset_index()
    st.plotly_chart(px.bar(hp, x="daypart", y="orders", title="Orders by time of day (local store time)"), width="stretch")

elif page == "Loyalty Program Impact":
    st.title("Loyalty Program Impact")
    st.caption("Q: How does membership affect spend and repeat orders? Member = any order flagged is_loyalty.")
    lc = load("agg_loyalty_comparison")
    lc = lc[pd.to_datetime(lc.as_of_date) == as_of].copy()
    lc["group"] = lc.is_loyalty_member.map({True: "Loyalty member", False: "Non-member"})
    c = st.columns(4)
    for i, (col, lab) in enumerate([("avg_clv", "Avg CLV"), ("avg_order_value", "Avg order value"),
                                    ("repeat_rate_pct", "Repeat rate %"), ("avg_orders_per_customer", "Orders / customer")]):
        m = lc.set_index("group")[col].astype(float)
        mem, non = m.get("Loyalty member", 0), m.get("Non-member", 0)
        c[i].metric(lab + " (members)", f"{mem:,.2f}", f"{(mem - non) / non * 100:+.0f}% vs non-members" if non else None)
    melt = lc.melt(id_vars="group", value_vars=["avg_clv", "avg_order_value", "repeat_rate_pct", "avg_orders_per_customer"])
    melt["value"] = melt["value"].astype(float)
    st.plotly_chart(px.bar(melt, x="variable", y="value", color="group", barmode="group", title="Members vs non-members"),
                    width="stretch")
    st.plotly_chart(px.box(snap.assign(group=snap.is_loyalty_member.map({True: "Loyalty member", False: "Non-member"}),
                                       clv=snap.lifetime_value.astype(float)),
                           x="group", y="clv", points=False, log_y=True, title="CLV distribution (log scale)"), width="stretch")
    st.dataframe(lc.drop(columns=["is_loyalty_member"]), width="stretch")

elif page == "Location Performance":
    st.title("Location Performance")
    lp = o.groupby("location").agg(net_revenue=("net_amount", lambda s: s.astype(float).sum()), orders=("order_id", "count"),
                                   aov=("net_amount", lambda s: s.astype(float).mean()), items_per_order=("item_units", "mean"),
                                   active_days=("order_date", "nunique"), customers=("user_id", "nunique")).reset_index()
    rep = o.dropna(subset=["user_id"]).groupby(["location", "user_id"]).size().reset_index(name="n")
    lp = lp.merge(rep.groupby("location").n.apply(lambda s: (s >= 2).mean() * 100).rename("retention_pct").reset_index(), on="location", how="left")
    lp["orders_per_day"] = lp.orders / lp.active_days
    lp = lp.sort_values("net_revenue", ascending=False)
    lp["rank"] = range(1, len(lp) + 1)
    st.plotly_chart(px.bar(lp, x="location", y="net_revenue", color="aov", color_continuous_scale="Teal",
                           title="Net revenue by location (colour = average order value)"), width="stretch")
    left, right = st.columns(2)
    left.plotly_chart(px.scatter(lp, x="orders_per_day", y="aov", size="net_revenue", hover_name="location",
                              title="Traffic vs ticket size"), width="stretch")
    right.plotly_chart(px.scatter(lp, x="retention_pct", y="net_revenue", hover_name="location",
                              title="Customer retention % (2+ orders) vs revenue"), width="stretch")
    st.dataframe(lp.round(2), width="stretch", hide_index=True)
    st.info("Top performers combine high orders/day with above-median retention. "
            "Bottom-quartile stores with good AOV but low traffic are candidates for local promotion, not cuts.")

elif page == "Pricing & Discount Effectiveness":
    st.title("Pricing & Discount Effectiveness")
    st.caption("A discount = an add-on row with a negative OPTION_PRICE. Gross = items + add-ons; net = gross − discounts.")
    disc = o[o.is_discounted]
    c = st.columns(4)
    c[0].metric("Discounted orders", f"{len(disc):,}", f"{len(disc) / max(1, len(o)):.1%} of orders")
    c[1].metric("Discount given", money(o.discount_amount.astype(float).sum()))
    c[2].metric("AOV discounted", money(disc.net_amount.astype(float).mean() if len(disc) else 0))
    c[3].metric("AOV full price", money(o[~o.is_discounted].net_amount.astype(float).mean() if len(o) else 0))
    if len(disc) == 0:
        st.warning("No negative-priced add-ons exist in this data, so no order qualifies as discounted under the "
                   "agreed rule. The pipeline and charts are ready; see the design doc (data finding #6) for the "
                   "question to raise with the SME.")
    m = o.assign(month=o.order_date.dt.to_period("M").dt.to_timestamp(),
                 type=o.is_discounted.map({True: "Discounted", False: "Full price"}))
    mm = m.groupby(["month", "type"]).agg(gross=("gross_amount", lambda s: s.astype(float).sum()),
                                          net=("net_amount", lambda s: s.astype(float).sum()),
                                          orders=("order_id", "count")).reset_index()
    st.plotly_chart(px.bar(mm, x="month", y="net", color="type", title="Monthly net revenue: discounted vs full price"),
                    width="stretch")
    ba = load("agg_discount_before_after")
    if len(ba):
        st.subheader("Do discounts bring customers back?")
        s = ba[["orders_before", "orders_after"]].astype(float).mean()
        st.plotly_chart(px.bar(x=["30 days before first discount", "30 days after"], y=s.values,
                               title="Average orders per customer"), width="stretch")
