"""Market intelligence dashboard for curated NSE Spark outputs."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT    = Path(__file__).resolve().parents[2]
CURATED = ROOT / "dataset" / "processed" / "spark_output"
ML_OUT  = ROOT / "dataset" / "processed" / "ml_output"
FINANCIALS = ROOT / "dataset" / "raw" / "company_master" / "india_quarterly_results_sample.csv"

st.set_page_config(
    page_title="NSE | MarketLens",
    page_icon="◈",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Manrope:wght@400;500;600;700;800&display=swap');
:root { --ink:#17231f; --muted:#73817b; --green:#087e62; --line:#e7ece8; --canvas:#f6f8f6; }
html, body, [class*="css"] { font-family:'DM Sans',sans-serif; }
.stApp { background:var(--canvas); color:var(--ink); }
.block-container { max-width:1380px; padding-top:2rem; padding-bottom:3rem; }
[data-testid="stSidebar"] { background:#fff; border-right:1px solid var(--line); }
[data-testid="stSidebar"] > div:first-child { padding-top:1.6rem; }
[data-testid="stSidebar"] [data-testid="stRadio"] label { padding:.35rem 0; font-weight:500; }
h1,h2,h3 { font-family:'Manrope',sans-serif!important; letter-spacing:-.035em!important; color:var(--ink)!important; }
h1 { font-size:2.1rem!important; font-weight:800!important; margin-bottom:.15rem!important; }
h3 { font-size:1.05rem!important; font-weight:700!important; }
p, .stCaption { color:var(--muted); }
[data-testid="stMetric"] { background:#fff; padding:1.1rem 1.2rem; border:1px solid var(--line); border-radius:14px; box-shadow:0 3px 12px rgba(20,50,38,.025); }
[data-testid="stMetricLabel"] { color:#718078; font-size:.79rem; font-weight:600; }
[data-testid="stMetricValue"] { font-family:'Manrope',sans-serif; font-size:1.6rem; font-weight:750; color:#17231f; }
[data-testid="stPlotlyChart"] { background:#fff; border:1px solid var(--line); border-radius:15px; padding:8px 10px 2px; box-shadow:0 3px 12px rgba(20,50,38,.025); }
[data-testid="stDataFrame"] { border:1px solid var(--line); border-radius:12px; overflow:hidden; }
.eyebrow { color:#0b8064; text-transform:uppercase; letter-spacing:.14em; font-size:.68rem; font-weight:700; margin-bottom:.55rem; }
.hero { background:linear-gradient(115deg,#102e28 0%,#124e40 65%,#14745a 100%); padding:2rem 2.25rem; border-radius:20px; color:#fff; margin:0 0 1.4rem; position:relative; overflow:hidden; }
.hero:after { content:''; position:absolute; width:260px;height:260px;border:1px solid rgba(255,255,255,.12);border-radius:50%;right:5%;top:-140px; }
.hero h1 { color:#fff!important; font-size:2rem!important; margin:0!important; }
.hero p  { color:#c2d8d0; margin:.4rem 0 0; font-size:.93rem; }
.hero .eyebrow { color:#81d9bc; }
.sh { margin:1.4rem 0 .7rem; }
.sh h3 { margin:0; }
.sh p  { margin:.15rem 0 0; font-size:.8rem; color:var(--muted); }
div[data-testid="stSelectbox"] label,
div[data-testid="stMultiSelect"] label { color:#53635b; font-weight:600; }
[data-testid="stAppDeployButton"] { display:none; }
</style>
""", unsafe_allow_html=True)


# ── Helpers ──────────────────────────────────────────────────────────────────

def chart(fig, height: int = 350):
    fig.update_layout(
        height=height, margin=dict(l=12, r=16, t=48, b=12),
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="DM Sans, sans-serif", color="#53635b", size=11),
        title=dict(font=dict(family="Manrope, sans-serif", size=14, color="#17231f"), x=.02, y=.97),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=.98, title=None),
        hoverlabel=dict(bgcolor="#102e28", font_color="white"),
    )
    fig.update_xaxes(showgrid=False, linecolor="#e7ece8", tickfont=dict(color="#7b8982"))
    fig.update_yaxes(showgrid=True, gridcolor="#edf1ee", zeroline=False, tickfont=dict(color="#7b8982"))
    st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})


def sh(title: str, note: str = ""):
    note_html = f'<p>{note}</p>' if note else ""
    st.markdown(f'<div class="sh"><h3>{title}</h3>{note_html}</div>', unsafe_allow_html=True)


# ── Data loaders — all cached so they never re-run on rerender ───────────────

@st.cache_data(show_spinner=False)
def load_table(name: str) -> pd.DataFrame:
    p = CURATED / name
    return pd.read_parquet(p) if p.exists() else pd.DataFrame()


@st.cache_data(show_spinner="Loading price history…")
def load_prices(symbols: tuple[str, ...], ymin: int, ymax: int) -> pd.DataFrame:
    import pyarrow.dataset as ds
    p = CURATED / "prices_clean"
    if not p.exists() or not symbols:
        return pd.DataFrame()
    d = ds.dataset(p, format="parquet", partitioning="hive")
    filt = (ds.field("symbol").isin(list(symbols))
            & (ds.field("year") >= ymin)
            & (ds.field("year") <= ymax))
    cols = [c for c in ("date","symbol","series","close","volume","daily_return","year")
            if c in d.schema.names]
    return d.to_table(columns=cols, filter=filt).to_pandas()


# ── ML data — static: loaded once, cached forever in this session ─────────────

@st.cache_data(show_spinner=False)
def load_ml_summary() -> dict:
    p = ML_OUT / "ml_run_summary.json"
    return json.loads(p.read_text()) if p.exists() else {}


@st.cache_data(show_spinner=False)
def load_clusters() -> pd.DataFrame:
    p = ML_OUT / "stock_clusters.parquet"
    return pd.read_parquet(p) if p.exists() else pd.DataFrame()


@st.cache_data(show_spinner=False)
def load_anomalies() -> pd.DataFrame:
    p = ML_OUT / "anomalies.parquet"
    if not p.exists():
        return pd.DataFrame()
    df = pd.read_parquet(p)
    df["date"] = pd.to_datetime(df["date"])
    return df


@st.cache_data(show_spinner=False)
def load_predictions() -> pd.DataFrame:
    p = ML_OUT / "ml_direction_predictions.csv"
    return pd.read_csv(p) if p.exists() else pd.DataFrame()


# ── Bootstrap ─────────────────────────────────────────────────────────────────

stock   = load_table("stock_summary")
yearly  = load_table("yearly_summary")
monthly = load_table("monthly_summary")
daily   = load_table("daily_market_summary")

st.sidebar.markdown('<div class="eyebrow">NSE · DATA TERMINAL</div>', unsafe_allow_html=True)
st.sidebar.markdown("## ◈ MarketLens")
st.sidebar.caption("NSE historical analytics · Spark local")
st.sidebar.markdown("---")

page = st.sidebar.radio(
    "WORKSPACE",
    ["Market Overview", "Stock Explorer", "Market Trends",
     "Company Fundamentals", "Correlation & Risk", "ML Insights",
     "Data Quality"],
    label_visibility="visible",
)
st.sidebar.markdown("---")

if stock.empty:
    st.warning("No curated data found. Run the ETL first: `run.bat etl`")
    st.stop()

series_list = sorted(stock.series.dropna().unique())
sel_series  = st.sidebar.multiselect("Series", series_list, default=series_list)
universe    = stock[stock.series.isin(sel_series)]
if universe.empty:
    st.info("Select at least one trading series.")
    st.stop()


# ── PAGE: Market Overview ─────────────────────────────────────────────────────
if page == "Market Overview":
    latest = pd.to_datetime(daily.date, errors="coerce").max() if not daily.empty else pd.NaT
    lbl    = latest.strftime("%d %b %Y") if pd.notna(latest) else "CURATED HISTORY"
    st.markdown(
        f'<div class="hero"><div class="eyebrow">MARKET PULSE · {lbl}</div>'
        '<h1>See the market in context.</h1>'
        '<p>NSE price history, liquidity, and annual coverage — all in one view.</p></div>',
        unsafe_allow_html=True,
    )

    active_daily = daily[daily.series.isin(sel_series)] if not daily.empty else daily
    obs      = int(yearly[yearly.series.isin(sel_series)].total_records.sum()) if not yearly.empty else 0
    sessions = int(active_daily.date.nunique()) if not active_daily.empty else 0
    date_min = pd.to_datetime(active_daily.date, errors="coerce").min() if sessions else pd.NaT
    date_max = pd.to_datetime(active_daily.date, errors="coerce").max() if sessions else pd.NaT

    c1, c2, c3 = st.columns(3)
    c1.metric("Price observations",  f"{obs:,}")
    c2.metric("Listed symbols",       f"{universe.symbol.nunique():,}")
    c3.metric("History covered",      f"{date_min:%Y} — {date_max:%Y}" if sessions else "—")

    if not yearly.empty:
        view = yearly[yearly.series.isin(sel_series)].copy()
        left, right = st.columns(2)
        left.plotly_chart(
            px.area(view, x="year", y="total_records", color="series", markers=True,
                    title="Daily observations by year",
                    color_discrete_sequence=["#087e62","#68b89d","#d6a75d"])
            .update_traces(line_width=2, fill="tozeroy", opacity=.18),
            use_container_width=True,
        )
        right.plotly_chart(
            px.bar(view, x="year", y="total_volume", color="series", barmode="stack",
                   title="Traded volume by year",
                   color_discrete_sequence=["#087e62","#68b89d","#d6a75d"]),
            use_container_width=True,
        )


# ── PAGE: Stock Explorer ──────────────────────────────────────────────────────
elif page == "Stock Explorer":
    st.markdown('<div class="eyebrow">SINGLE SECURITY</div>', unsafe_allow_html=True)
    st.title("Stock Explorer")
    st.caption("Long-term price behaviour for any listed symbol.")

    symbol = st.selectbox("Symbol", sorted(universe.symbol.unique()))
    srows  = universe[universe.symbol == symbol].sort_values("series")
    sseries = st.selectbox("Series", srows.series.tolist())
    row    = srows[srows.series == sseries].iloc[0]
    y0, y1 = pd.to_datetime(row.first_date).year, pd.to_datetime(row.last_date).year
    years  = st.slider("History window", int(y0), int(y1), (int(y0), int(y1))) if y1 > y0 else (int(y0), int(y1))

    hist = load_prices((symbol,), *years)
    hist = hist[hist.series == sseries].sort_values("date")

    c1, c2, c3 = st.columns(3)
    c1.metric("Latest close",        f"\u20b9{row.latest_close:,.2f}")
    c2.metric("Period return",        f"{row.period_price_return:.1%}"   if pd.notna(row.period_price_return)   else "—")
    c3.metric("Annualized volatility",f"{row.annualized_volatility:.1%}" if pd.notna(row.annualized_volatility) else "—")

    if not hist.empty:
        fig = px.line(hist, x="date", y="close",
                      title=f"{symbol} · closing price",
                      color_discrete_sequence=["#087e62"])
        fig.update_traces(line_width=2)
        chart(fig, 420)
    else:
        st.info("No price data for this selection.")


# ── PAGE: Market Trends ───────────────────────────────────────────────────────
elif page == "Market Trends":
    st.markdown('<div class="eyebrow">LIQUIDITY & PARTICIPATION</div>', unsafe_allow_html=True)
    st.title("Market Trends")
    st.caption("Monthly trading volume across the selected NSE series.")

    if monthly.empty:
        st.info("Monthly summary not available. Run ETL first.")
    else:
        trend = monthly[monthly.series.isin(sel_series)].copy()
        trend["month_start"] = pd.to_datetime(trend.month_start)
        chart(
            px.area(trend, x="month_start", y="total_volume", color="series",
                    title="Monthly traded volume",
                    color_discrete_sequence=["#087e62","#d6a75d","#638aa2"]),
            360,
        )


# ── PAGE: Company Fundamentals ────────────────────────────────────────────────
elif page == "Company Fundamentals":
    st.markdown('<div class="eyebrow">QUARTERLY FILINGS</div>', unsafe_allow_html=True)
    st.title("Company Fundamentals")
    st.caption("Reported financials with original reporting basis preserved.")

    if not FINANCIALS.exists():
        st.info("Quarterly financial sample not found.")
    else:
        fin = pd.read_csv(FINANCIALS, low_memory=False)
        company = st.selectbox("Company", sorted(fin.company_name.dropna().unique()))
        part    = fin[fin.company_name == company].copy()
        bases   = sorted(part.basis.dropna().unique())
        basis   = st.selectbox("Reporting basis", ["All available", *bases])
        if basis != "All available":
            part = part[part.basis == basis]
        part["quarter_end"] = pd.to_datetime(part.quarter_end, errors="coerce")
        metric = st.selectbox("Metric", ["revenue_inr", "net_profit_inr", "ebitda_inr"])
        chart(
            px.bar(part.sort_values("quarter_end"), x="quarter_end", y=metric,
                   color="basis", title=f"{company} · {metric.replace('_',' ')}",
                   color_discrete_sequence=["#087e62","#d6a75d"]),
            380,
        )
        st.caption("Coverage is uneven. Names are not joined to NSE symbols.")


# ── PAGE: Correlation & Risk ──────────────────────────────────────────────────
elif page == "Correlation & Risk":
    st.markdown('<div class="eyebrow">RETURNS & DISPERSION</div>', unsafe_allow_html=True)
    st.title("Correlation & Risk")
    st.caption("Return co-movement and realized volatility across selected symbols.")

    risk_series = st.selectbox("Series", sel_series)
    symbols     = st.multiselect(
        "Compare symbols",
        sorted(universe.symbol.unique()),
        default=sorted(universe.symbol.unique())[:5],
        max_selections=10,
    )
    available = pd.to_numeric(yearly.year, errors="coerce").dropna().astype(int).unique() if not yearly.empty else []

    if len(symbols) >= 2 and len(available):
        lo, hi = int(min(available)), int(max(available))
        yrange = st.slider("Years", lo, hi, (max(lo, hi - 4), hi)) if hi > lo else (lo, hi)
        hist   = load_prices(tuple(symbols), *yrange)
        hist   = hist[hist.series == risk_series]
        ret    = hist.pivot_table(index="date", columns="symbol", values="daily_return", aggfunc="mean")
        if ret.shape[1] >= 2:
            corr = ret.corr(min_periods=30)
            chart(
                px.imshow(corr, text_auto=".2f",
                          color_continuous_scale=[[0,"#bd6659"],[.5,"#f4f5ef"],[1,"#087e62"]],
                          zmin=-1, zmax=1, title="Daily return correlation"),
                max(370, min(580, 160 + 38 * len(symbols))),
            )
        else:
            st.info("Not enough overlapping observations.")
    else:
        st.info("Choose at least two symbols to compare.")


# ── PAGE: ML Insights (static — reads pre-computed files) ────────────────────
elif page == "ML Insights":
    st.markdown('<div class="eyebrow">MACHINE LEARNING · SPARK MLLIB + SCIKIT-LEARN</div>', unsafe_allow_html=True)
    st.title("ML Insights")

    ml_summary = load_ml_summary()
    if not ml_summary:
        st.warning("ML outputs not found. Run the ML pipeline once from run.bat (option 2).")
        st.code("run.bat ml", language="bat")
        st.stop()

    tab1, tab2, tab3 = st.tabs(["Stock Clustering", "Anomaly Detection", "Direction Prediction"])

    # ── Clustering ───────────────────────────────────────────────────────────
    with tab1:
        cl = load_clusters()
        if cl.empty:
            st.info("Clustering data not found. Run the ML pipeline.")
        else:
            st.caption("K-Means (k=5) on annualized volatility, period return, and log average volume · EQ series")
            label_col = "cluster_label" if "cluster_label" in cl.columns else "cluster"
            col_map = {
                "Low Volatility":  "#087e62",
                "Moderate-Low":    "#68b89d",
                "Moderate":        "#d6a75d",
                "Moderate-High":   "#c47d3a",
                "High Volatility": "#bd4949",
            }
            chart(
                px.scatter(
                    cl, x="annualized_volatility", y="period_price_return",
                    color=label_col, size="log_avg_volume", size_max=16,
                    hover_data=["symbol", "latest_close", "trading_days"],
                    title="Volatility vs Return — coloured by cluster, sized by liquidity",
                    color_discrete_map=col_map,
                    labels={"annualized_volatility": "Ann. Volatility",
                            "period_price_return": "Period Return",
                            label_col: "Cluster"},
                ),
                500,
            )
            sh("Top stocks per cluster", "10 highest-volume stocks")
            sel = st.selectbox("Cluster", sorted(cl[label_col].unique()))
            sub = (cl[cl[label_col] == sel]
                     .sort_values("average_volume", ascending=False)
                     .head(10)[["symbol","latest_close","annualized_volatility",
                                "period_price_return","trading_days"]]
                     .copy())
            sub["annualized_volatility"] = sub["annualized_volatility"].map("{:.1%}".format)
            sub["period_price_return"]   = sub["period_price_return"].map("{:.1%}".format)
            st.dataframe(
                sub.rename(columns={"annualized_volatility":"Ann. Vol.",
                                    "period_price_return":"Period Ret.",
                                    "latest_close":"Last Close (₹)",
                                    "trading_days":"Trading Days"}),
                use_container_width=True, hide_index=True,
            )

    # ── Anomaly Detection ─────────────────────────────────────────────────────
    with tab2:
        an = load_anomalies()
        if an.empty:
            st.info("Anomaly data not found. Run the ML pipeline.")
        else:
            st.caption("Daily returns flagged as anomalous: z-score > 3σ from each stock's history, or outside the 1.5×IQR fence.")
            an["month"] = an["date"].dt.to_period("M").astype(str)
            monthly_an  = an.groupby("month").size().reset_index(name="count")
            chart(
                px.bar(monthly_an, x="month", y="count",
                       title="Anomalous events per month",
                       color_discrete_sequence=["#c47d3a"]),
                300,
            )
            top_sym = (an.groupby("symbol").size()
                         .reset_index(name="count")
                         .sort_values("count", ascending=False)
                         .head(15))
            chart(
                px.bar(top_sym, x="count", y="symbol", orientation="h",
                       title="Top 15 symbols by anomaly count",
                       color_discrete_sequence=["#087e62"]),
                380,
            )

    # ── Direction Prediction ──────────────────────────────────────────────────
    with tab3:
        pred = load_predictions()
        if pred.empty:
            st.info("Prediction data not found. Run the ML pipeline.")
        else:
            st.caption(
                "Random Forest trained per symbol on rolling-return and volume features. "
                "Train: all years except last. Test: most recent year."
            )
            pred_s = pred.sort_values("auc", ascending=False)
            left, right = st.columns(2)
            left.plotly_chart(
                px.bar(pred_s, x="symbol", y="accuracy",
                       title="Prediction accuracy per symbol",
                       color="accuracy",
                       color_continuous_scale=["#9fcbbb","#087e62"],
                       labels={"accuracy":"Accuracy"}),
                use_container_width=True,
            )
            right.plotly_chart(
                px.bar(pred_s, x="symbol", y="auc",
                       title="ROC-AUC per symbol",
                       color="auc",
                       color_continuous_scale=["#9fcbbb","#087e62"],
                       labels={"auc":"AUC"}),
                use_container_width=True,
            )
            show = [c for c in ["symbol","test_year","test_samples","accuracy","auc","precision","recall"]
                    if c in pred.columns]
            st.dataframe(pred[show].sort_values("auc", ascending=False),
                         use_container_width=True, hide_index=True)


# ── PAGE: Data Quality ────────────────────────────────────────────────────────
else:
    st.markdown('<div class="eyebrow">PIPELINE TRANSPARENCY</div>', unsafe_allow_html=True)
    st.title("Data Quality")
    st.caption("ETL validation results from the last Spark run.")

    report = CURATED / "quality_report.json"
    if report.exists():
        quality = json.loads(report.read_text(encoding="utf-8"))
        rows = pd.DataFrame([
            {"check": k.replace("_"," ").title(), "rows": v}
            for k, v in quality.items()
            if k.endswith("_rows") and isinstance(v, (int, float))
        ])
        if not rows.empty:
            chart(
                px.bar(rows.sort_values("rows"), x="rows", y="check",
                       orientation="h", title="Quality check findings",
                       color="rows", color_continuous_scale=["#a9cfc0","#087e62"]),
                max(260, 34 * len(rows)),
            )
        with st.expander("Full ETL report"):
            st.json(quality)
    else:
        st.info("No quality report. Run ETL first: `run.bat etl`")
