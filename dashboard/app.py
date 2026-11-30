"""Streamlit dashboard. All data comes from the FastAPI service over HTTP.

Run (the API must be running):
    uv run streamlit run dashboard/app.py
"""

import os
from datetime import date, timedelta

import httpx
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

API_URL = os.getenv("API_URL", "http://localhost:8000")

st.set_page_config(page_title="Macro Platform", layout="wide")


@st.cache_data(ttl=300)
def fetch(path: str, params: tuple = ()) -> list[dict]:
    """GET a JSON list from the API. Cached 5 minutes. `params` is a tuple of pairs (hashable)."""
    response = httpx.get(f"{API_URL}{path}", params=dict(params), timeout=30)
    response.raise_for_status()
    return response.json()


def load_rates(start: date, end: date) -> pd.DataFrame:
    """Daily rates between two dates as a dataframe sorted oldest first."""
    rows = fetch(
        "/rates",
        (("start", start.isoformat()), ("end", end.isoformat()), ("limit", "5000")),
    )
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["rate_date"] = pd.to_datetime(df["rate_date"])
    return df.sort_values("rate_date").reset_index(drop=True)


def inverted_periods(df: pd.DataFrame) -> list[tuple[pd.Timestamp, pd.Timestamp]]:
    """Collapse consecutive inverted days into (start, end) periods for shading."""
    periods, start, prev = [], None, None
    for row in df.dropna(subset=["is_curve_inverted"]).itertuples():
        if row.is_curve_inverted and start is None:
            start = row.rate_date
        if not row.is_curve_inverted and start is not None:
            periods.append((start, prev))
            start = None
        prev = row.rate_date
    if start is not None:
        periods.append((start, prev))
    return periods


st.title("Macro-Financial Data Platform")
st.caption("Source: Bank of Canada Valet API · Pipeline: Dagster + dbt · Served by FastAPI")

# ---- Data freshness ---------------------------------------------------------
try:
    freshness = pd.DataFrame(fetch("/freshness"))
except Exception as exc:
    st.error(f"Cannot reach the API at {API_URL}: {exc}")
    st.stop()

stale_count = int(freshness["is_stale"].sum())
if stale_count:
    st.error(f"{stale_count} series are stale")
else:
    st.success("All series are fresh")
with st.expander("Freshness details"):
    st.dataframe(freshness, use_container_width=True, hide_index=True)

# ---- Sidebar controls -------------------------------------------------------
st.sidebar.header("Filters")
default_start = date.today() - timedelta(days=365 * 6)
start_date, end_date = st.sidebar.date_input(
    "Date range", value=(default_start, date.today()), min_value=date(2015, 1, 1)
)
df = load_rates(start_date, end_date)
if df.empty:
    st.warning("No data in the selected range")
    st.stop()


# ---- KPI row ----------------------------------------------------------------
def last_valid(frame: pd.DataFrame, column: str) -> tuple[float | None, pd.Timestamp | None]:
    """Latest non-null value of a column and its date.

    Series are published at different times, so the newest row of the wide table
    can be incomplete. Each KPI therefore uses its own latest available value.
    """
    valid = frame.dropna(subset=[column])
    if valid.empty:
        return None, None
    last = valid.iloc[-1]
    return float(last[column]), last["rate_date"]


def kpi(slot, label: str, column: str, fmt: str) -> None:
    """Render one metric with its as-of date, or n/a if there is no data."""
    value, as_of = last_valid(df, column)
    if value is None:
        slot.metric(label, "n/a")
    else:
        slot.metric(label, fmt.format(value), help=f"As of {as_of.date()}")


c1, c2, c3, c4 = st.columns(4)
kpi(c1, "Policy rate", "policy_rate_pct", "{:.2f}%")
kpi(c2, "10Y yield", "yield_10y_pct", "{:.2f}%")
kpi(c3, "USD/CAD", "usdcad", "{:.4f}")
kpi(c4, "2s10s spread", "spread_2s10s_bps", "{:.0f} bps")

tab_rates, tab_curve, tab_spread, tab_fx, tab_macro = st.tabs(
    ["Rates", "Yield curve", "2s10s spread", "USD/CAD", "Inflation"]
)

# ---- Tab: rates over time ---------------------------------------------------
with tab_rates:
    fig = go.Figure()
    for col, name in [
        ("policy_rate_pct", "Policy rate"),
        ("corra_pct", "CORRA"),
        ("yield_2y_pct", "2Y yield"),
        ("yield_10y_pct", "10Y yield"),
    ]:
        fig.add_trace(go.Scatter(x=df["rate_date"], y=df[col], name=name, mode="lines"))
    fig.update_layout(yaxis_title="Percent", hovermode="x unified", height=450)
    st.plotly_chart(fig, use_container_width=True)

# ---- Tab: yield curve on a chosen date ---------------------------------------
with tab_curve:
    curve_df = df.dropna(subset=["yield_2y_pct", "yield_10y_pct"])
    if curve_df.empty:
        st.info("No complete yield data in the selected range")
    else:
        dates = curve_df["rate_date"].dt.date.tolist()
        chosen = st.select_slider("Date", options=dates, value=dates[-1])
        row = curve_df[curve_df["rate_date"].dt.date == chosen].iloc[0]
        maturities = ["2Y", "5Y", "10Y", "Long"]
        values = [row.yield_2y_pct, row.yield_5y_pct, row.yield_10y_pct, row.yield_long_pct]
        fig = go.Figure(go.Scatter(x=maturities, y=values, mode="lines+markers"))
        fig.update_layout(
            title=f"Government of Canada yield curve on {chosen}",
            yaxis_title="Yield (%)",
            height=450,
        )
        st.plotly_chart(fig, use_container_width=True)

# ---- Tab: 2s10s spread with inversion shading -------------------------------
with tab_spread:
    spread_df = df.dropna(subset=["spread_2s10s_bps"])
    fig = go.Figure(go.Scatter(x=spread_df["rate_date"], y=spread_df["spread_2s10s_bps"]))
    for p_start, p_end in inverted_periods(spread_df):
        fig.add_vrect(x0=p_start, x1=p_end, fillcolor="red", opacity=0.15, line_width=0)
    fig.add_hline(y=0, line_dash="dash", line_color="grey")
    fig.update_layout(yaxis_title="Basis points", height=450)
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Red shading = inverted curve (10Y yield below 2Y yield).")

# ---- Tab: FX ----------------------------------------------------------------
with tab_fx:
    fx_df = df.dropna(subset=["usdcad"])
    fig = go.Figure(go.Scatter(x=fx_df["rate_date"], y=fx_df["usdcad"], mode="lines"))
    fig.update_layout(yaxis_title="CAD per USD", height=450)
    st.plotly_chart(fig, use_container_width=True)

# ---- Tab: inflation vs policy rate -------------------------------------------
with tab_macro:
    macro = pd.DataFrame(
        fetch(
            "/macro/monthly",
            (("start", start_date.isoformat()), ("end", end_date.isoformat())),
        )
    )
    if macro.empty:
        st.info("No monthly data in the selected range")
    else:
        macro["month_start"] = pd.to_datetime(macro["month_start"])
        fig = go.Figure()
        for col, name in [
            ("policy_rate_pct", "Policy rate"),
            ("cpi_yoy_pct", "CPI inflation (y/y)"),
            ("real_policy_rate_pct", "Real policy rate"),
        ]:
            fig.add_trace(go.Scatter(x=macro["month_start"], y=macro[col], name=name, mode="lines"))
        fig.add_hline(y=0, line_dash="dash", line_color="grey")
        fig.update_layout(yaxis_title="Percent", hovermode="x unified", height=450)
        st.plotly_chart(fig, use_container_width=True)
        st.caption(
            "Real policy rate = monthly average policy rate minus y/y CPI inflation. "
            "CPI is published monthly with a lag, so the latest month may be missing."
        )
