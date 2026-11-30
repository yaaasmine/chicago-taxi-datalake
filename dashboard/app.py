"""BI dashboard on the gold layer. It reads the Gold API (it is just another consumer of the serving layer)."""

from __future__ import annotations

import os

import altair as alt
import pandas as pd
import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://api:8000").rstrip("/")
BLUE = "#2a78d6"
CATEGORICAL = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"]
DAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]

st.set_page_config(page_title="Chicago Taxi Trips", layout="wide")


@st.cache_data(ttl=60, show_spinner=False)
def fetch(path: str, **params) -> pd.DataFrame | dict:
    resp = requests.get(f"{API_URL}{path}", params=params, timeout=30)
    resp.raise_for_status()
    body = resp.json()
    return pd.DataFrame(body) if isinstance(body, list) else body


def money(x: float) -> str:
    return f"${x / 1e6:,.1f}M" if x >= 1e6 else f"${x:,.0f}"


st.title("Chicago Taxi Trips")
try:
    summary = fetch("/kpis/summary")
except requests.RequestException as exc:
    st.error(f"The gold layer is not available yet: run the Dagster pipeline first. ({exc})")
    st.stop()

st.caption(f"{summary['first_day']} → {summary['last_day']} · source: City of Chicago SODA API · gold layer (Delta)")

quality = fetch("/quality")
bronze_rows = int(quality.loc[quality.category != "FLAG", "rows"].sum())
rejected = int(quality.loc[quality.category == "REJECT", "rows"].sum())

cols = st.columns(6)
cols[0].metric("Trips", f"{summary['trips']:,}")
cols[1].metric("Revenue", money(summary["total_revenue"]))
cols[2].metric("Average trip", f"${summary['avg_trip_total']:.2f}")
cols[3].metric("Average duration", f"{summary['avg_duration_min']:.1f} min")
cols[4].metric("Active taxis / day", f"{summary['avg_active_taxis_per_day']:,.0f}")
cols[5].metric("Rows rejected", f"{rejected / bronze_rows:.2%}", help=f"{rejected:,} of {bronze_rows:,} raw rows")

overview, demand, zones, dq = st.tabs(["Overview", "Demand", "Zones & companies", "Data quality"])

with overview:
    daily = fetch("/kpis/daily")
    daily["trip_date"] = pd.to_datetime(daily["trip_date"])
    hover = alt.selection_point(fields=["trip_date"], nearest=True, on="pointerover", empty=False)

    def daily_chart(field: str, title: str, fmt: str) -> alt.Chart:
        base = alt.Chart(daily).encode(x=alt.X("trip_date:T", title=None))
        line = base.mark_line(color=BLUE, strokeWidth=2).encode(y=alt.Y(f"{field}:Q", title=title))
        points = (
            base.mark_point(color=BLUE, size=60, filled=True)
            .encode(
                y=f"{field}:Q",
                opacity=alt.condition(hover, alt.value(1), alt.value(0)),
                tooltip=[alt.Tooltip("trip_date:T", title="Day"), alt.Tooltip(f"{field}:Q", title=title, format=fmt)],
            )
            .add_params(hover)
        )
        rule = base.mark_rule(color="#a3a29c").encode(opacity=alt.condition(hover, alt.value(0.6), alt.value(0)))
        return (line + points + rule).properties(height=260, title=title)

    left, right = st.columns(2)
    left.altair_chart(daily_chart("total_revenue", "Revenue per day (USD)", ",.0f"), width="stretch")
    right.altair_chart(daily_chart("trips", "Trips per day", ","), width="stretch")
    left, right = st.columns(2)
    left.altair_chart(daily_chart("avg_duration_min", "Average duration (min)", ".1f"), width="stretch")
    right.altair_chart(daily_chart("avg_miles", "Average distance (miles)", ".2f"), width="stretch")
    st.caption("Distance and speed averages leave out the trips flagged zero_distance or speed_outlier.")

    st.subheader("By month")
    st.dataframe(
        fetch("/kpis/monthly"),
        hide_index=True,
        width="stretch",
        column_config={
            "month": "Month",
            "trips": st.column_config.NumberColumn("Trips", format="localized"),
            "total_revenue": st.column_config.NumberColumn("Revenue (USD)", format="dollar"),
            "avg_trip_total": st.column_config.NumberColumn("Average trip (USD)", format="dollar"),
            "avg_duration_min": st.column_config.NumberColumn("Average duration (min)", format="%.1f"),
            "tip_rate": st.column_config.NumberColumn("Tip rate", format="percent"),
        },
    )

with demand:
    hourly = fetch("/demand/hourly")
    heat = (
        alt.Chart(hourly)
        .mark_rect(stroke="white", strokeWidth=2, cornerRadius=2)
        .encode(
            x=alt.X("trip_hour:O", title="Hour of day"),
            y=alt.Y("day_name:N", sort=DAYS, title=None),
            color=alt.Color("trips:Q", scale=alt.Scale(scheme="blues"), title="Trips"),
            tooltip=[
                "day_name",
                "trip_hour",
                alt.Tooltip("trips:Q", format=","),
                alt.Tooltip("avg_trip_total:Q", title="Avg trip (USD)", format=".2f"),
            ],
        )
        .properties(height=300, title="When do people take a taxi?")
    )
    st.altair_chart(heat, width="stretch")

    payments = fetch("/payments")
    st.subheader("Payment types")
    st.caption("Cash tips are not recorded by the meter: compare tip rates within a payment type, not across.")
    bars = (
        alt.Chart(payments)
        .mark_bar(color=BLUE, cornerRadiusEnd=4)
        .encode(
            x=alt.X("trips:Q", title="Trips"),
            y=alt.Y("payment_type:N", sort="-x", title=None),
            tooltip=[
                "payment_type",
                alt.Tooltip("trips:Q", format=","),
                alt.Tooltip("total_revenue:Q", format=",.0f"),
                alt.Tooltip("tip_rate:Q", format=".1%"),
            ],
        )
        .properties(height=220)
    )
    st.altair_chart(bars, width="stretch")
    st.dataframe(payments, hide_index=True, width="stretch")

with zones:
    n = st.slider("Number of zones / companies", 5, 30, 10)
    top_zones = fetch("/zones/top", limit=n)
    st.altair_chart(
        alt.Chart(top_zones)
        .mark_bar(color=BLUE, cornerRadiusEnd=4)
        .encode(
            x=alt.X("trips:Q", title="Trips"),
            y=alt.Y("zone_name:N", sort="-x", title=None),
            tooltip=[
                "zone_name",
                alt.Tooltip("trips:Q", format=","),
                alt.Tooltip("share_of_trips:Q", format=".1%"),
                alt.Tooltip("avg_trip_total:Q", title="Avg trip (USD)", format=".2f"),
            ],
        )
        .properties(height=max(200, 26 * n), title="Top pickup zones (community areas)"),
        width="stretch",
    )
    top_companies = fetch("/companies/top", limit=n)
    st.altair_chart(
        alt.Chart(top_companies)
        .mark_bar(color=BLUE, cornerRadiusEnd=4)
        .encode(
            x=alt.X("trips:Q", title="Trips"),
            y=alt.Y("company:N", sort="-x", title=None),
            tooltip=[
                "company",
                alt.Tooltip("trips:Q", format=","),
                "taxis",
                "trips_per_taxi",
                alt.Tooltip("tip_rate:Q", format=".1%"),
            ],
        )
        .properties(height=max(200, 26 * n), title="Top companies"),
        width="stretch",
    )

with dq:
    st.markdown(
        "Every raw row lands in exactly one place: **kept** in silver or **rejected** to quarantine "
        "(with the reason). **Flags** mark kept rows with a suspicious field, left out of the averages they "
        "would distort. Dagster checks that `bronze = kept + rejected` for every month."
    )
    rejects = quality[quality.category == "REJECT"]
    flags = quality[quality.category == "FLAG"]
    left, right = st.columns(2)
    for col, df, title in ((left, rejects, "Rejected rows by reason"), (right, flags, "Flagged rows by flag")):
        order = df.groupby("rule")["rows"].sum().sort_values(ascending=False).index.tolist()
        col.altair_chart(
            alt.Chart(df)
            .mark_bar(stroke="white", strokeWidth=2)
            .encode(
                x=alt.X("source_month:N", title=None),
                y=alt.Y("rows:Q", title="Rows"),
                color=alt.Color(
                    "rule:N",
                    sort=order,
                    scale=alt.Scale(domain=order, range=CATEGORICAL[: len(order)]),
                    title=None,
                    legend=alt.Legend(orient="bottom"),
                ),
                order=alt.Order("rows:Q", sort="descending"),
                tooltip=[
                    "source_month",
                    "rule",
                    alt.Tooltip("rows:Q", format=","),
                    alt.Tooltip("share_of_month:Q", title="Share of month", format=".2%"),
                ],
            )
            .properties(height=300, title=title),
            width="stretch",
        )
    st.dataframe(quality, hide_index=True, width="stretch")
