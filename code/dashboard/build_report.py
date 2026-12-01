"""Build a self-contained, offline NSE analytics dashboard from curated outputs.

Run after the Spark ETL (or ML pipeline):
    python code/dashboard/build_report.py

The report intentionally reads the compact curated tables. It scans only a
small liquid-stock shortlist from the year-partitioned price table for the
interactive stock and risk pages; it never collects the full price history.
"""
from __future__ import annotations

import json
import math
import re
import unicodedata
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import plotly.io as pio
from plotly.subplots import make_subplots

ROOT = Path(__file__).resolve().parents[2]
PROCESSED = ROOT / "dataset" / "processed"
SPARK = PROCESSED / "spark_output"
ML = PROCESSED / "ml_output"
RAW_COMPANIES = ROOT / "dataset" / "raw" / "company_master"
REPORT_PATH = PROCESSED / "dashboard_report.html"
GREEN = "#0B8066"
INK = "#182824"
MUTED = "#71807A"
PALETTE = ["#0B8066", "#E39A42", "#5974B8", "#D06B61", "#7E66A6", "#4D9AA0"]
TOP_STOCKS = 20


def _json(value) -> str:
    """Serialize data safely for inline script blocks."""
    return json.dumps(value, ensure_ascii=False, allow_nan=False, default=str).replace("</", "<\\/")


def _clean_records(frame: pd.DataFrame) -> list[dict]:
    records = frame.replace({np.nan: None, pd.NaT: None}).to_dict("records")
    return [{k: (None if pd.isna(v) else (v.isoformat() if hasattr(v, "isoformat") else v))
             for k, v in row.items()} for row in records]


def _load_table(name: str) -> pd.DataFrame:
    path = SPARK / name
    if not path.exists():
        raise FileNotFoundError(f"Curated table is missing: {path}. Run the ETL first.")
    return pd.read_parquet(path)


def _normalize_company_name(value: object) -> str:
    text = unicodedata.normalize("NFKD", str(value or "")).encode("ascii", "ignore").decode()
    text = re.sub(r"\b(limited|ltd)\b", " ", text, flags=re.I)
    return re.sub(r"[^A-Z0-9]", "", text.upper())


def _prepare_reference_outputs(prices_symbols: set[str]) -> dict:
    """Create auditable reference comparisons and conservative mapping candidates."""
    PROCESSED.mkdir(parents=True, exist_ok=True)
    official_path = RAW_COMPANIES / "EQUITY_L.csv"
    if not official_path.exists():
        # Some archive copies keep a space before the extension.
        official_path = RAW_COMPANIES / "EQUITY_L .csv"
    secondary_path = RAW_COMPANIES / "data" / "nse_security_master.csv"
    financial_path = RAW_COMPANIES / "india_quarterly_results_sample.csv"
    if not official_path.exists():
        raise FileNotFoundError(f"Official NSE company master is missing: {official_path}")
    if not financial_path.exists():
        raise FileNotFoundError(f"Quarterly financial sample is missing: {financial_path}")

    official = pd.read_csv(official_path, dtype="string").fillna("")
    official.columns = [str(c).strip().upper() for c in official.columns]
    required = {"SYMBOL", "NAME OF COMPANY", "ISIN NUMBER"}
    if not required.issubset(official.columns):
        raise ValueError(f"Official master lacks expected columns: {sorted(required - set(official.columns))}")
    for col in official.columns:
        official[col] = official[col].astype("string").str.strip()
    official["SYMBOL"] = official["SYMBOL"].str.upper()
    official["_norm_name"] = official["NAME OF COMPANY"].map(_normalize_company_name)
    official["_isin"] = official["ISIN NUMBER"].str.upper().str.strip()

    duplicate_isins = (official.loc[official["_isin"].ne("")]
                       .groupby("_isin", dropna=False)
                       .agg(row_count=("SYMBOL", "size"), symbols=("SYMBOL", lambda x: ", ".join(sorted(set(x)))))
                       .reset_index().query("row_count > 1")
                       .rename(columns={"_isin": "isin"}))
    duplicate_isins.to_csv(PROCESSED / "duplicate_isins.csv", index=False)

    if secondary_path.exists():
        secondary = pd.read_csv(secondary_path, dtype="string").fillna("")
        secondary.columns = [str(c).strip().lower() for c in secondary.columns]
        sec_symbols = set(secondary.get("nse_symbol", pd.Series(dtype="string")).str.upper().str.strip()) - {""}
        sec_isins = set(secondary.get("isin", pd.Series(dtype="string")).str.upper().str.strip()) - {""}
    else:
        secondary = pd.DataFrame()
        sec_symbols, sec_isins = set(), set()
    official_symbols = set(official["SYMBOL"].dropna().astype(str)) - {""}
    official_isins = set(official["_isin"].dropna().astype(str)) - {""}
    comparison = pd.DataFrame([
        {"comparison": "Official NSE master rows", "count": int(len(official))},
        {"comparison": "Official NSE distinct symbols", "count": int(len(official_symbols))},
        {"comparison": "Official NSE distinct non-empty ISINs", "count": int(len(official_isins))},
        {"comparison": "Duplicate-ISIN groups in official master", "count": int(len(duplicate_isins))},
        {"comparison": "Secondary master rows", "count": int(len(secondary))},
        {"comparison": "Symbols present in both masters", "count": int(len(official_symbols & sec_symbols))},
        {"comparison": "Official symbols absent from secondary master", "count": int(len(official_symbols - sec_symbols))},
        {"comparison": "Secondary symbols absent from official master", "count": int(len(sec_symbols - official_symbols))},
        {"comparison": "ISINs present in both masters", "count": int(len(official_isins & sec_isins))},
        {"comparison": "Historical price symbols absent from current official snapshot", "count": int(len(prices_symbols - official_symbols))},
    ])
    comparison.to_csv(PROCESSED / "company_master_comparison.csv", index=False)

    financial = pd.read_csv(financial_path)
    financial.columns = [str(c).strip() for c in financial.columns]
    financial["company_name"] = financial["company_name"].astype("string").str.strip()
    financial["basis"] = financial["basis"].astype("string").str.strip().replace("", pd.NA).fillna("Not stated")
    financial["quarter_end"] = pd.to_datetime(financial["quarter_end"], errors="coerce")
    for col in ("revenue_inr", "net_profit_inr", "ebitda_inr", "revenue_yoy_pct", "net_profit_yoy_pct", "fiscal_year"):
        if col in financial:
            financial[col] = pd.to_numeric(financial[col], errors="coerce")
    financial = financial.dropna(subset=["company_name", "quarter_end"]).copy()
    duplicate_financials = int(financial.duplicated(["company_name", "quarter_end", "basis"], keep=False).sum())
    financial_export = financial.copy()
    financial_export["quarter_end"] = financial_export["quarter_end"].dt.strftime("%Y-%m-%d")
    financial_export.to_csv(PROCESSED / "financial_results_clean.csv", index=False)

    symbols_by_name: dict[str, set[str]] = {}
    names_by_symbol = {}
    for row in official[["SYMBOL", "NAME OF COMPANY", "_norm_name"]].itertuples(index=False, name=None):
        symbol, company_name, normalized = row
        if normalized and symbol:
            symbols_by_name.setdefault(normalized, set()).add(str(symbol))
            names_by_symbol[str(symbol)] = str(company_name)
    company_names = sorted(set(financial["company_name"].dropna().astype(str)))
    candidates = []
    for company in company_names:
        matches = sorted(symbols_by_name.get(_normalize_company_name(company), set()))
        candidates.append({
            "financial_company_name": company,
            "candidate_nse_symbol": matches[0] if len(matches) == 1 else "",
            "candidate_nse_company_name": names_by_symbol.get(matches[0], "") if len(matches) == 1 else "",
            "candidate_count": len(matches),
            "match_method": "exact normalized company name" if matches else "none",
            "review_status": "NEEDS_REVIEW" if len(matches) == 1 else ("AMBIGUOUS" if matches else "UNMATCHED"),
        })
    candidates_df = pd.DataFrame(candidates)
    candidates_df.to_csv(PROCESSED / "company_financial_mapping_candidates.csv", index=False)
    exact_candidates = int((candidates_df["candidate_count"] == 1).sum()) if len(candidates_df) else 0
    ambiguous_candidates = int((candidates_df["candidate_count"] > 1).sum()) if len(candidates_df) else 0
    unmatched_companies = int((candidates_df["candidate_count"] == 0).sum()) if len(candidates_df) else 0
    quality = {
        "official_master_rows": int(len(official)),
        "official_master_symbols": int(len(official_symbols)),
        "official_master_distinct_isins": int(len(official_isins)),
        "duplicate_isin_groups": int(len(duplicate_isins)),
        "duplicate_isin_rows_involved": int(duplicate_isins["row_count"].sum()) if len(duplicate_isins) else 0,
        "secondary_master_rows": int(len(secondary)),
        "symbols_in_both_masters": int(len(official_symbols & sec_symbols)),
        "official_only_symbols": int(len(official_symbols - sec_symbols)),
        "secondary_only_symbols": int(len(sec_symbols - official_symbols)),
        "historical_price_symbols_not_in_current_master": int(len(prices_symbols - official_symbols)),
        "financial_rows": int(len(financial)),
        "financial_companies": int(len(company_names)),
        "financial_duplicate_rows_on_company_quarter_basis": duplicate_financials,
        "financial_missing_basis_rows": int(financial["basis"].eq("Not stated").sum()),
        "financial_missing_revenue_rows": int(financial["revenue_inr"].isna().sum()),
        "financial_missing_net_profit_rows": int(financial["net_profit_inr"].isna().sum()),
        "financial_missing_ebitda_rows": int(financial["ebitda_inr"].isna().sum()),
        "exact_name_mapping_candidates_needing_review": exact_candidates,
        "exact_name_candidate_coverage_percent": round(100 * exact_candidates / len(company_names), 2) if company_names else 0.0,
        "ambiguous_financial_company_names": ambiguous_candidates,
        "unmatched_financial_company_names": unmatched_companies,
        "mapping_reviewed": False,
        "financial_price_join_enabled": False,
        "policy": "Exact normalized name matches are review candidates only; no company-to-price join is enabled.",
    }
    (PROCESSED / "reference_quality_report.json").write_text(json.dumps(quality, indent=2), encoding="utf-8")
    return {"quality": quality, "comparison": comparison, "duplicate_isins": duplicate_isins,
            "candidates": candidates_df, "financial": financial}


def _figure_html(fig: go.Figure, include_plotly: bool) -> tuple[str, bool]:
    chart_height = int(fig.layout.height or 360)
    fig.update_layout(
        title_text="", height=chart_height,
        template="plotly_white", font={"family": "Inter, Segoe UI, sans-serif", "color": INK},
        margin={"l": 58, "r": 24, "t": 16, "b": 48},
        paper_bgcolor="white", plot_bgcolor="white", hoverlabel={"font_size": 12},
        legend={"orientation": "h", "y": -0.2, "x": 0},
    )
    html = pio.to_html(fig, full_html=False, include_plotlyjs="inline" if include_plotly else False,
                       default_height=f"{chart_height}px", default_width="100%",
                       config={"responsive": True, "displaylogo": False, "modeBarButtonsToRemove": ["lasso2d", "select2d"]})
    return html, False


def _card(label: str, value: str, detail: str = "") -> str:
    return f'<div class="kpi"><div class="kpi-label">{label}</div><div class="kpi-value">{value}</div><div class="kpi-detail">{detail}</div></div>'


def _format_count(value: float | int) -> str:
    return f"{int(value):,}"


def _money(value: float | int) -> str:
    value = float(value or 0)
    if abs(value) >= 1e12:
        return f"₹{value / 1e12:,.2f}T"
    if abs(value) >= 1e9:
        return f"₹{value / 1e9:,.2f}B"
    if abs(value) >= 1e7:
        return f"₹{value / 1e7:,.2f}Cr"
    return f"₹{value:,.0f}"


def _empty_note(message: str) -> str:
    return f'<div class="note">{message}</div>'


def _small_table(frame: pd.DataFrame, limit: int = 20) -> str:
    if frame.empty:
        return _empty_note("No rows are available for this view.")
    display = frame.head(limit).copy()
    return display.to_html(index=False, escape=True, border=0, classes="data-table", na_rep="—")


def _market_returns(prices: pd.DataFrame, symbols: list[str], monthly: bool = False) -> pd.DataFrame:
    if prices.empty or not symbols:
        return pd.DataFrame()
    subset = prices.loc[prices["symbol"].isin(symbols)].copy()
    subset["date"] = pd.to_datetime(subset["date"])
    if monthly:
        subset["month"] = subset["date"].dt.to_period("M")
        subset = subset.sort_values("date").groupby(["symbol", "month"], as_index=False).tail(1)
        subset = subset.sort_values(["symbol", "date"])
        subset["ret"] = subset.groupby("symbol")["close"].pct_change()
        subset["date"] = subset["date"].dt.to_period("M").dt.to_timestamp()
    else:
        subset["ret"] = pd.to_numeric(subset["daily_return"], errors="coerce")
    return subset[["date", "symbol", "ret"]].dropna()


def _load_detail_prices(stock_summary: pd.DataFrame) -> tuple[dict, pd.DataFrame, list[str]]:
    eq = stock_summary.loc[(stock_summary["series"] == "EQ") & (stock_summary["trading_days"] >= 252)]
    symbols = eq.nlargest(TOP_STOCKS, "total_volume")["symbol"].astype(str).tolist()
    if not symbols:
        return {}, pd.DataFrame(), []
    path = SPARK / "prices_clean"
    if not path.exists():
        return {}, pd.DataFrame(), symbols
    import pyarrow.dataset as ds

    dataset = ds.dataset(path.as_posix(), format="parquet", exclude_invalid_files=True)
    available = set(dataset.schema.names)
    columns = [c for c in ("date", "symbol", "series", "close", "daily_return", "volume") if c in available]
    table = dataset.to_table(columns=columns, filter=ds.field("symbol").isin(symbols))
    frame = table.to_pandas()
    if not frame.empty:
        frame["date"] = pd.to_datetime(frame["date"])
        frame["close"] = pd.to_numeric(frame["close"], errors="coerce")
        frame["daily_return"] = pd.to_numeric(frame["daily_return"], errors="coerce")
        frame["volume"] = pd.to_numeric(frame["volume"], errors="coerce")
    payload = {}
    for (symbol, series), grp in frame.sort_values("date").groupby(["symbol", "series"]):
        key = f"{symbol}|{series}"
        payload[key] = [
            {"date": row.date.strftime("%Y-%m-%d"), "close": float(row.close),
             "return": None if pd.isna(row.daily_return) else float(row.daily_return),
             "volume": int(row.volume) if not pd.isna(row.volume) else 0}
            for row in grp.itertuples(index=False)
        ]
    return payload, frame, symbols


def build_report() -> Path:
    PROCESSED.mkdir(parents=True, exist_ok=True)
    stock = _load_table("stock_summary")
    yearly = _load_table("yearly_summary")
    monthly = _load_table("monthly_summary")
    daily = _load_table("daily_market_summary")
    quality_path = SPARK / "quality_report.json"
    if not quality_path.exists():
        raise FileNotFoundError(f"ETL quality report is missing: {quality_path}")
    quality = json.loads(quality_path.read_text(encoding="utf-8"))
    for frame, col in ((monthly, "month_start"), (daily, "date"), (stock, "first_date"), (stock, "last_date")):
        if col in frame:
            frame[col] = pd.to_datetime(frame[col], errors="coerce")

    prices_symbols = set(stock["symbol"].dropna().astype(str))
    refs = _prepare_reference_outputs(prices_symbols)
    financial = refs["financial"].copy()
    financial["quarter_end"] = pd.to_datetime(financial["quarter_end"], errors="coerce")
    financial_coverage = (financial.groupby("company_name", dropna=True)
                          .agg(quarters=("quarter_end", "nunique"), first_quarter=("quarter_end", "min"),
                               last_quarter=("quarter_end", "max"),
                               reporting_bases=("basis", lambda x: ", ".join(sorted(set(x)))),
                               missing_revenue=("revenue_inr", lambda x: int(x.isna().sum())),
                               missing_profit=("net_profit_inr", lambda x: int(x.isna().sum())),
                               missing_ebitda=("ebitda_inr", lambda x: int(x.isna().sum())))
                          .reset_index())
    fin_payload_cols = [c for c in ("company_name", "quarter_end", "fiscal_year", "quarter", "basis", "sector",
                                      "revenue_inr", "net_profit_inr", "ebitda_inr", "revenue_yoy_pct", "net_profit_yoy_pct")
                        if c in financial]
    fin_payload = financial[fin_payload_cols].copy()
    fin_payload["quarter_end"] = fin_payload["quarter_end"].dt.strftime("%Y-%m-%d")
    for col in fin_payload.columns:
        if pd.api.types.is_numeric_dtype(fin_payload[col]):
            fin_payload[col] = fin_payload[col].replace([np.inf, -np.inf], np.nan)

    stock_payload, stock_detail, stock_symbols = _load_detail_prices(stock)
    inline_plotly = True
    figures: list[str] = []

    def figure(fig: go.Figure) -> str:
        nonlocal inline_plotly
        result, _ = _figure_html(fig, inline_plotly)
        inline_plotly = False
        figures.append(result)
        return result

    first_date = pd.to_datetime(daily["date"]).min()
    last_date = pd.to_datetime(daily["date"]).max()
    date_coverage = f"{first_date:%d %b %Y} – {last_date:%d %b %Y}" if pd.notna(first_date) else "Coverage unavailable"
    daily_by_date = daily.groupby("date", as_index=False).agg(volume=("total_volume", "sum"), turnover=("total_turnover", "sum"))
    series_records = yearly.groupby("series", as_index=False)["total_records"].sum().sort_values("total_records", ascending=False)
    monthly_market = monthly.groupby("month_start", as_index=False).agg(volume=("total_volume", "sum"), turnover=("total_turnover", "sum"))
    year_market = yearly.groupby("year", as_index=False).agg(volume=("total_volume", "sum"), turnover=("total_turnover", "sum"))
    year_market["year"] = pd.to_numeric(year_market["year"], errors="coerce").astype(int).astype(str)
    top_volume = stock.groupby("symbol", as_index=False)["total_volume"].sum().nlargest(15, "total_volume")
    top_eq = stock.loc[stock["series"] == "EQ"].copy()
    top_eq_full = top_eq.loc[top_eq["trading_days"] >= 252]

    overview_volume = px.line(monthly_market, x="month_start", y="volume", title="Monthly traded volume", labels={"month_start": "Month", "volume": "Shares traded"})
    overview_year = px.bar(year_market, x="year", y="volume", title="Yearly market volume", labels={"year": "Year", "volume": "Shares traded"})
    series_fig = px.pie(series_records, names="series", values="total_records", hole=0.62, title="Record share by NSE series", color_discrete_sequence=PALETTE)
    leaders_fig = px.bar(top_volume.sort_values("total_volume"), x="total_volume", y="symbol", orientation="h", title="Most active symbols by cumulative volume", labels={"symbol": "Symbol", "total_volume": "Shares traded"}, color_discrete_sequence=[GREEN])
    leaders_fig.update_layout(height=440)
    yearly_turnover = px.line(year_market, x="year", y="turnover", markers=True, title="Yearly reported turnover", labels={"year": "Year", "turnover": "Reported traded value (INR)"})
    monthly_by_series = px.line(monthly, x="month_start", y="total_volume", color="series", title="Monthly volume by series", labels={"month_start": "Month", "total_volume": "Shares traded"}, color_discrete_sequence=PALETTE)
    eq_daily = daily.loc[daily["series"] == "EQ"].copy()
    return_hist = px.histogram(eq_daily, x="mean_stock_return", nbins=70, title="Distribution of daily mean EQ returns", labels={"mean_stock_return": "Daily mean stock return", "count": "Trading dates"}, color_discrete_sequence=[GREEN])
    observed = top_eq_full.sort_values("period_price_return")
    extremes = pd.concat([observed.head(10), observed.tail(10)]).drop_duplicates("symbol")
    extremes_fig = px.bar(extremes.sort_values("period_price_return"), x="period_price_return", y="symbol", orientation="h", title="Full-history observed price-return extremes (≥252 sessions)", labels={"period_price_return": "Price return from first to last close", "symbol": "Symbol"}, color="period_price_return", color_continuous_scale=["#D06B61", "#F3F5F3", GREEN])
    vol_rank = top_eq_full.nlargest(20, "annualized_volatility").sort_values("annualized_volatility")
    vol_fig = px.bar(vol_rank, x="annualized_volatility", y="symbol", orientation="h", title="Highest full-history annualized volatility (≥252 sessions)", labels={"annualized_volatility": "Annualized volatility (daily stdev × √252)", "symbol": "Symbol"}, color_discrete_sequence=["#5974B8"])
    monthly["calendar_month"] = monthly["month_start"].dt.month
    season = monthly.groupby("calendar_month", as_index=False)["total_volume"].mean()
    season_fig = px.bar(season, x="calendar_month", y="total_volume", title="Average market volume by calendar month", labels={"calendar_month": "Month of year", "total_volume": "Average shares traded"}, color_discrete_sequence=[GREEN])

    # Initial risk charts use the same small EQ shortlist exposed by the selector.
    risk_symbols = top_eq_full.nlargest(5, "total_volume")["symbol"].astype(str).tolist()
    risk_rets = _market_returns(stock_detail, risk_symbols)
    if not risk_rets.empty:
        risk_matrix = risk_rets.pivot(index="date", columns="symbol", values="ret").dropna()
    else:
        risk_matrix = pd.DataFrame()
    if len(risk_matrix) >= 30:
        corr = risk_matrix.corr()
        corr_fig = px.imshow(corr, text_auto=".2f", zmin=-1, zmax=1, color_continuous_scale="RdBu", origin="lower", title=f"Daily Pearson correlation · {len(risk_matrix):,} overlapping sessions")
        pair = risk_matrix.iloc[:, :2] if risk_matrix.shape[1] >= 2 else risk_matrix
        scatter_fig = px.scatter(pair, x=pair.iloc[:, 0], y=pair.iloc[:, 1], title="Pairwise daily return comparison", labels={"x": pair.columns[0], "y": pair.columns[-1]})
        cumulative = (1 + risk_matrix).cumprod() - 1
        cum_fig = px.line(cumulative, title="Cumulative price returns · unadjusted close", labels={"index": "Date", "value": "Cumulative price return"})
    else:
        corr_fig = go.Figure().update_layout(title="Correlation needs at least 30 overlapping observations")
        scatter_fig = go.Figure().update_layout(title="Pairwise returns unavailable")
        cum_fig = go.Figure().update_layout(title="Cumulative returns unavailable")
    initial_vol = top_eq_full.nlargest(5, "total_volume").sort_values("annualized_volatility")
    risk_vol_fig = px.bar(initial_vol, x="annualized_volatility", y="symbol", orientation="h", title="Annualized historical volatility", labels={"annualized_volatility": "Daily standard deviation × √252", "symbol": "Symbol"}, color_discrete_sequence=[GREEN])

    quality_rules = ["bad_key_rows", "bad_series_rows", "bad_price_rows", "bad_volume_rows", "bad_ohlc_rows", "bad_turnover_rows", "bad_trades_rows", "duplicate_rows"]
    quality_labels = ["Invalid keys", "Unsupported series", "Invalid prices", "Invalid volume", "OHLC issues", "Invalid turnover", "Invalid trades", "Duplicate key rows"]
    rejection = pd.DataFrame({"rule": quality_labels, "rows": [int(quality.get(k, 0) or 0) for k in quality_rules]})
    rejection_fig = px.bar(rejection, x="rule", y="rows", title="ETL validation counts by rule (rules may overlap)", labels={"rule": "Validation rule", "rows": "Rows flagged"}, color_discrete_sequence=["#D06B61"])
    records_year_series = yearly.groupby(["year", "series"], as_index=False)["total_records"].sum()
    quality_year_fig = px.bar(records_year_series, x="year", y="total_records", color="series", title="Retained price rows by year and series", labels={"year": "Year", "total_records": "Rows"}, color_discrete_sequence=PALETTE)
    metric_missing = pd.DataFrame({
        "metric": ["Basis not stated", "Revenue", "Net profit", "EBITDA", "Revenue YoY", "Net profit YoY"],
        "missing_rows": [int(financial["basis"].eq("Not stated").sum()), int(financial["revenue_inr"].isna().sum()),
                         int(financial["net_profit_inr"].isna().sum()), int(financial["ebitda_inr"].isna().sum()),
                         int(financial["revenue_yoy_pct"].isna().sum()), int(financial["net_profit_yoy_pct"].isna().sum())],
    })
    missing_fig = px.bar(metric_missing, x="metric", y="missing_rows", title="Quarterly financial sample missingness", labels={"metric": "Field", "missing_rows": "Rows missing"}, color_discrete_sequence=["#E39A42"])

    source_files = list((ROOT / "dataset" / "raw" / "nse").rglob("*.parquet"))
    input_bytes = sum(p.stat().st_size for p in source_files)
    output_parquets = list(SPARK.rglob("*.parquet"))
    output_bytes = sum(p.stat().st_size for p in output_parquets)
    quality_mtime = datetime.fromtimestamp(quality_path.stat().st_mtime).astimezone().strftime("%d %b %Y %H:%M %Z")
    hdfs_report_path = PROCESSED / "hdfs_integration_report.json"
    hdfs_report = json.loads(hdfs_report_path.read_text(encoding="utf-8")) if hdfs_report_path.exists() else None
    yarn_report_path = PROCESSED / "hdfs_integration_yarn_report.json"
    yarn_report = json.loads(yarn_report_path.read_text(encoding="utf-8")) if yarn_report_path.exists() else None
    plan_path = SPARK / "prices_execution_plan.txt"
    plan_status = '<a href="spark_output/prices_execution_plan.txt">Formatted physical plan saved</a>' if plan_path.exists() else "Physical plan not generated yet"
    cluster_path = ML / "stock_clusters.parquet"
    anomaly_path = ML / "anomalies.parquet"
    cluster_count = int(pd.read_parquet(cluster_path, columns=["symbol"]).shape[0]) if cluster_path.exists() else None
    anomaly_count = int(pd.read_parquet(anomaly_path, columns=["symbol"]).shape[0]) if anomaly_path.exists() else None
    prediction_path = ML / "ml_direction_predictions.csv"
    prediction_count = int(len(pd.read_csv(prediction_path))) if prediction_path.exists() else None

    # Coverage and financial missingness are small enough to embed for browser-side filters.
    financial_records = _clean_records(fin_payload)
    stock_stats = top_eq_full.nlargest(TOP_STOCKS, "total_volume")[
        ["symbol", "trading_days", "latest_close", "annualized_volatility", "period_price_return", "total_volume"]
    ].copy()
    stock_stats_payload = _clean_records(stock_stats)
    stock_options = [
        {"key": key, "symbol": key.split("|")[0], "series": key.split("|")[1], "rows": rows}
        for key, rows in stock_payload.items()
    ]

    report_cards = "".join([
        _card("Trading symbols", _format_count(quality.get("distinct_symbols", 0)), "Distinct symbol strings"),
        _card("Trading dates", _format_count(daily["date"].nunique()), date_coverage),
        _card("Price observations", _format_count(quality.get("clean_rows", 0)), "After ETL validation"),
        _card("Traded volume", _format_count(daily_by_date["volume"].sum()), "Shares, all retained series"),
        _card("Reported turnover", _money(daily_by_date["turnover"].sum()), "Source field documented as INR"),
        _card("Mean daily volume", _format_count(daily_by_date["volume"].mean()), "Summed across securities"),
    ])

    overview = f"""
    <section class="page active" id="overview"><div class="page-head"><div><div class="eyebrow">MARKET OVERVIEW</div><h1>Market activity, at a glance</h1><p>{date_coverage} · Daily NSE securities history across EQ, BE and BZ.</p></div><span class="pill">{_format_count(quality.get('clean_rows', 0))} retained observations</span></div>
      <div class="kpis">{report_cards}</div><div class="grid two"><article class="panel"><h2>Monthly traded volume</h2>{figure(overview_volume)}</article><article class="panel"><h2>Yearly traded volume</h2>{figure(overview_year)}</article><article class="panel"><h2>Series mix</h2><p class="subtle">Series are exchange classifications, not sectors.</p>{figure(series_fig)}</article><article class="panel"><h2>Most active symbols</h2>{figure(leaders_fig)}</article></div>
      <div class="note">Prices are daily and use unadjusted closes. Reported turnover is shown in INR as described in the source dataset documentation. Activity metrics are not complete liquidity measures.</div>
    </section>"""

    stock_controls = """
      <div class="controls"><label>Stock<select id="stock-selector"></select></label><label>From<input id="stock-from" type="date"></label><label>To<input id="stock-to" type="date"></label></div>
      <div class="kpis" id="stock-kpis"></div><div class="grid two"><article class="panel"><h2>Unadjusted closing price</h2><div id="stock-price-chart"></div></article><article class="panel"><h2>Daily price return</h2><div id="stock-return-chart"></div></article><article class="panel wide"><h2>Daily traded volume</h2><div id="stock-volume-chart"></div></article></div>
      <div class="note">The selector contains the 20 EQ symbols with the highest cumulative volume and at least 252 sessions. Returns are calculated within each symbol from unadjusted closing prices; corporate actions can affect them.</div>"""
    stock_page = f'<section class="page" id="stock"><div class="page-head"><div><div class="eyebrow">STOCK EXPLORER</div><h1>Explore a trading history</h1><p>Symbol-level price, return and volume from the curated daily observations.</p></div></div>{stock_controls}</section>'

    trends = f"""
    <section class="page" id="trends"><div class="page-head"><div><div class="eyebrow">MARKET TRENDS</div><h1>Activity and observed performance</h1><p>Long-run market volume, turnover and full-history stock measures.</p></div></div>
      <div class="grid two"><article class="panel"><h2>Monthly volume by series</h2>{figure(monthly_by_series)}</article><article class="panel"><h2>Yearly reported turnover</h2>{figure(yearly_turnover)}</article><article class="panel"><h2>Daily mean return distribution</h2><p class="subtle">Each value is the cross-sectional mean return for one EQ trading date.</p>{figure(return_hist)}</article><article class="panel"><h2>Price-return extremes</h2>{figure(extremes_fig)}</article><article class="panel"><h2>Volatility ranking</h2>{figure(vol_fig)}</article><article class="panel"><h2>Volume seasonality</h2>{figure(season_fig)}</article></div>
      <div class="note">“Return” here means the observed change from first to last unadjusted close over each symbol’s available history. It is not an investment-performance ranking. Volatility is the sample standard deviation of daily returns multiplied by √252.</div>
    </section>"""

    company_names = sorted(financial["company_name"].dropna().astype(str).unique().tolist())
    exact_candidates = refs["candidates"].loc[refs["candidates"]["candidate_count"] == 1].head(30)
    map_table = exact_candidates[["financial_company_name", "candidate_nse_symbol", "candidate_nse_company_name", "review_status"]].rename(columns={"financial_company_name": "Financial company", "candidate_nse_symbol": "Candidate NSE symbol", "candidate_nse_company_name": "NSE master name", "review_status": "Status"})
    mapping_summary = (
        f"{_format_count(refs['quality']['exact_name_mapping_candidates_needing_review'])} exact-name candidates "
        f"({refs['quality']['exact_name_candidate_coverage_percent']:.1f}% of financial companies); "
        f"{_format_count(refs['quality']['unmatched_financial_company_names'])} unmatched and "
        f"{_format_count(refs['quality']['ambiguous_financial_company_names'])} ambiguous."
    )
    financial_page = f"""
    <section class="page" id="fundamentals"><div class="page-head"><div><div class="eyebrow">COMPANY FUNDAMENTALS</div><h1>Quarterly financial coverage</h1><p>Browse the supplied financial sample by company, reporting basis and measure.</p></div><span class="pill">{_format_count(len(financial))} source rows</span></div>
      <div class="controls"><label>Company<select id="financial-company"></select></label><label>Reporting basis<select id="financial-basis"><option value="All">All available basis labels</option></select></label><label>Measure<select id="financial-metric"><option value="revenue_inr">Revenue (INR)</option><option value="net_profit_inr">Net profit (INR)</option><option value="ebitda_inr">EBITDA (INR)</option><option value="revenue_yoy_pct">Revenue YoY (%)</option><option value="net_profit_yoy_pct">Net profit YoY (%)</option></select></label></div>
      <div id="financial-summary" class="kpis"></div><article class="panel"><h2 id="financial-chart-title">Quarterly financial trend</h2><div id="financial-chart"></div></article>
      <div class="grid two"><article class="panel"><h2>Financial sample coverage</h2><p class="subtle">Coverage is uneven; missing values are part of the source sample.</p>{figure(missing_fig)}{_small_table(financial_coverage.sort_values("quarters", ascending=False).rename(columns={"company_name": "Company", "quarters": "Quarters", "first_quarter": "First quarter", "last_quarter": "Last quarter", "reporting_bases": "Basis labels", "missing_revenue": "Revenue missing", "missing_profit": "Profit missing", "missing_ebitda": "EBITDA missing"}), 12)}</article><article class="panel"><h2>Exact-name mapping candidates</h2><p class="subtle">{mapping_summary} Candidates still need manual review before joining prices.</p>{_small_table(map_table, 20)}</article></div>
      <div class="note">Standalone and consolidated reports remain separate. Rows with no stated basis are labeled “Not stated.” The financial sample is not joined to daily prices: exact-name candidates are unreviewed, and exchange codes in the sample may refer to BSE.</div>
    </section>"""

    risk_controls = f"""
      <div class="controls"><label>Symbols<select id="risk-symbols" multiple size="6"></select></label><label>Return frequency<select id="risk-frequency"><option value="daily">Daily</option><option value="monthly">Monthly</option></select></label><label>Correlation method<select id="risk-method"><option value="pearson">Pearson</option><option value="spearman">Spearman</option></select></label></div>
      <div class="note" id="risk-overlap">Correlation uses complete-case dates shared by the selected symbols and requires at least 30 aligned observations.</div>
      <div class="grid two"><article class="panel"><h2>Return correlation</h2><div id="risk-correlation"></div></article><article class="panel"><h2>Pairwise returns</h2><div id="risk-scatter"></div></article><article class="panel"><h2>Cumulative price return</h2><div id="risk-cumulative"></div></article><article class="panel"><h2>Annualized volatility</h2><div id="risk-volatility"></div></article></div>
      <div class="note">Returns are aligned by trading date; monthly returns use each month’s last close. Missing dates are excluded by complete-case alignment. Correlation describes association and does not show causation or guarantee hedging.</div>"""
    risk_page = f'<section class="page" id="risk"><div class="page-head"><div><div class="eyebrow">CORRELATION &amp; RISK</div><h1>Compare return behaviour</h1><p>Correlation, pairwise returns, cumulative price return and historical volatility.</p></div></div>{risk_controls}</section>'

    comparison = refs["comparison"]
    ref_cards = "".join([
        _card("Official NSE rows", _format_count(refs["quality"]["official_master_rows"]), "Current reference snapshot"),
        _card("Duplicate ISIN groups", _format_count(refs["quality"]["duplicate_isin_groups"]), "Listed in the audit table"),
        _card("Shared master symbols", _format_count(refs["quality"]["symbols_in_both_masters"]), "Official and secondary"),
        _card("Historical symbols outside snapshot", _format_count(refs["quality"]["historical_price_symbols_not_in_current_master"]), "May include delisted or renamed"),
        _card("Financial companies", _format_count(refs["quality"]["financial_companies"]), "Quarterly sample"),
        _card("Name candidates to review", _format_count(refs["quality"]["exact_name_mapping_candidates_needing_review"]), f"{_format_count(refs['quality']['unmatched_financial_company_names'])} unmatched; no joins enabled"),
    ])
    reference_table = comparison.rename(columns={"comparison": "Reference check", "count": "Count"})
    duplicate_table = refs["duplicate_isins"].rename(columns={"isin": "ISIN", "row_count": "Rows", "symbols": "Symbols"})
    if duplicate_table.empty:
        duplicate_table = pd.DataFrame([{"ISIN": "No duplicate non-empty ISINs found", "Rows": 0, "Symbols": "—"}])
    hdfs_status = (f"HDFS + Spark {hdfs_report.get('status', 'recorded')} · {hdfs_report.get('input_rows', 0):,} rows · replication 1" if hdfs_report else "HDFS integration has not been recorded in this checkout.")
    if yarn_report:
        hdfs_status += f"; Spark on YARN {yarn_report.get('status', 'recorded')} in {yarn_report.get('elapsed_seconds', 0):.1f}s"
    ml_items = []
    if cluster_count is not None:
        ml_items.append(f"{cluster_count:,} cluster rows")
    if anomaly_count is not None:
        ml_items.append(f"{anomaly_count:,} anomaly rows")
    if prediction_count is not None:
        ml_items.append(f"{prediction_count:,} prediction rows")
    ml_status = f"ML artifacts present: {', '.join(ml_items) or 'none'}"
    data_page = f"""
    <section class="page" id="quality"><div class="page-head"><div><div class="eyebrow">DATA QUALITY &amp; PIPELINE</div><h1>Evidence behind the charts</h1><p>ETL decisions, current reference coverage and local processing facts.</p></div><span class="pill">Artifact timestamp · {quality_mtime}</span></div>
      <div class="kpis">{_card('ETL status', 'Successful', f"Spark {quality.get('spark_version', 'unknown')} · {quality.get('execution_mode', 'unknown')}")}{_card('Input files', _format_count(quality.get('source_files', len(source_files))), f"{input_bytes / 1e9:.2f} GB raw Parquet")}{_card('Rows in / retained', f"{_format_count(quality.get('input_rows', 0))} / {_format_count(quality.get('clean_rows', 0))}", "All ETL validation rules reported")}{_card('Recorded ETL duration', f"{float(quality.get('elapsed_seconds', 0)):.2f}s", "Spark report metadata")}{_card('Curated Parquet files', _format_count(len(output_parquets)), f"{output_bytes / 1e6:.1f} MB saved")}{_card('Stored year partitions', _format_count(yearly['year'].nunique()), "Prices partitioned by year")}</div>
      <div class="grid two"><article class="panel"><h2>Quality rule counts</h2>{figure(rejection_fig)}<p class="subtle">Counts are reported per rule and can overlap; they should not be added to infer unique rejected rows.</p></article><article class="panel"><h2>Retained records by year</h2>{figure(quality_year_fig)}</article><article class="panel"><h2>Company-master audit</h2>{_small_table(reference_table, 20)}<h3>Duplicate ISIN review</h3>{_small_table(duplicate_table, 20)}</article><article class="panel"><h2>Financial-data coverage</h2>{figure(missing_fig)}<p class="subtle">{_format_count(refs['quality']['financial_rows'])} rows · { _format_count(refs['quality']['financial_companies'])} companies · { _format_count(refs['quality']['financial_missing_basis_rows'])} rows lack a reporting basis.</p></article></div>
      <div class="grid two"><article class="panel"><h2>Runtime and execution</h2><p><b>Mode:</b> Spark local[*] on Windows · {quality.get('cpu_count', 'unknown')} logical CPUs reported</p><p><b>ETL elapsed:</b> {float(quality.get('elapsed_seconds', 0)):.2f} seconds</p><p><b>Input:</b> {len(source_files)} Parquet files, {input_bytes / 1e9:.2f} GB</p><p><b>Output:</b> {len(output_parquets)} Parquet files, {output_bytes / 1e6:.1f} MB</p><p><b>Execution plan:</b> {plan_status}</p><p><b>HDFS:</b> {hdfs_status}</p><p><b>ML:</b> {ml_status}</p></article><article class="panel"><h2>Current limits</h2><ul><li>The current company master is a snapshot; historical symbols outside it are not automatically errors.</li><li>Exact name candidates need review. Financial results and stock returns are not joined.</li><li>Daily returns use unadjusted closes and may reflect corporate actions.</li><li>Zero-volume rows are preserved. This data does not include bid-ask spreads or order-book depth.</li><li>Single-node HDFS and YARN demonstrations do not establish multi-machine scaling.</li></ul></article></div>
      <div class="note">A quality report count of 0 for zero-volume rows means this ETL output observed no zero-volume records in the available cleaned price set; the cleaning logic still preserves them.</div>
    </section>"""

    nav = [("overview", "Market Overview"), ("stock", "Stock Explorer"), ("trends", "Market Trends"),
           ("fundamentals", "Company Fundamentals"), ("risk", "Correlation & Risk"), ("quality", "Data Quality & Pipeline")]
    nav_html = "".join(f'<button class="nav-link{" active" if i == 0 else ""}" data-page="{key}">{label}</button>' for i, (key, label) in enumerate(nav))
    all_pages = overview + stock_page + trends + financial_page + risk_page + data_page
    inline_data = f"""
    <script>
    const STOCK_DATA = {_json(stock_options)};
    const FINANCIAL_DATA = {_json(financial_records)};
    const FINANCIAL_COMPANIES = {_json(company_names)};
    const STOCK_STATS = {_json(stock_stats_payload)};
    </script>"""
    interactivity = r"""
    <script>
    const $ = (id) => document.getElementById(id);
    document.querySelectorAll('.nav-link').forEach((button) => button.addEventListener('click', () => {
      document.querySelectorAll('.nav-link').forEach((item) => item.classList.toggle('active', item === button));
      document.querySelectorAll('.page').forEach((page) => page.classList.toggle('active', page.id === button.dataset.page));
      window.dispatchEvent(new Event('resize'));
    }));
    const stockSelect = $('stock-selector');
    STOCK_DATA.forEach((item) => { const option = document.createElement('option'); option.value = item.key; option.textContent = `${item.symbol} · ${item.series}`; stockSelect.appendChild(option); });
    function selectedStockRows() {
      const item = STOCK_DATA.find((stock) => stock.key === stockSelect.value) || STOCK_DATA[0];
      if (!item) return [];
      const from = $('stock-from').value, to = $('stock-to').value;
      return item.rows.filter((row) => (!from || row.date >= from) && (!to || row.date <= to));
    }
    function updateStock() {
      const rows = selectedStockRows();
      if (!rows.length) return;
      const name = stockSelect.options[stockSelect.selectedIndex]?.textContent || '';
      const dates = rows.map((row) => row.date);
      const closes = rows.map((row) => row.close);
      const returns = rows.map((row) => row.return == null ? null : row.return * 100);
      const volumes = rows.map((row) => row.volume);
      Plotly.react('stock-price-chart', [{x: dates, y: closes, type:'scatter', mode:'lines', line:{color:'#0B8066',width:2}, name:'Close'}], {margin:{l:55,r:20,t:10,b:40}, xaxis:{title:'Date'}, yaxis:{title:'Close (INR)'}, hovermode:'x unified', template:'plotly_white', showlegend:false}, {responsive:true,displaylogo:false});
      Plotly.react('stock-return-chart', [{x: dates, y: returns, type:'bar', marker:{color:'#5974B8'}, name:'Daily return'}], {margin:{l:55,r:20,t:10,b:40}, xaxis:{title:'Date'}, yaxis:{title:'Daily return (%)'}, hovermode:'x unified', template:'plotly_white', showlegend:false}, {responsive:true,displaylogo:false});
      Plotly.react('stock-volume-chart', [{x: dates, y: volumes, type:'bar', marker:{color:'#E39A42'}, name:'Volume'}], {margin:{l:55,r:20,t:10,b:40}, xaxis:{title:'Date'}, yaxis:{title:'Shares'}, hovermode:'x unified', template:'plotly_white', showlegend:false}, {responsive:true,displaylogo:false});
      const close = closes.filter(Number.isFinite), validReturns = returns.filter(Number.isFinite), volume = volumes.filter(Number.isFinite);
      const first = close[0] || 0, last = close[close.length-1] || 0;
      const mean = validReturns.reduce((a,b)=>a+b,0) / Math.max(validReturns.length,1) / 100;
      const variance = validReturns.reduce((a,b)=>a+Math.pow(b/100-mean,2),0) / Math.max(validReturns.length-1,1);
      const vol = Math.sqrt(variance*252)*100;
      const kpis = [
        ['Latest close', `₹${last.toLocaleString('en-IN',{maximumFractionDigits:2})}`, `${rows[rows.length-1].date}`],
        ['Period price return', `${first ? ((last/first-1)*100).toFixed(2) : '—'}%`, 'Unadjusted closes'],
        ['Observed range', `₹${Math.min(...close).toFixed(2)} – ₹${Math.max(...close).toFixed(2)}`, 'Selected dates'],
        ['Annualized volatility', `${vol.toFixed(2)}%`, 'Daily stdev × √252'],
        ['Average volume', `${Math.round(volume.reduce((a,b)=>a+b,0)/Math.max(volume.length,1)).toLocaleString('en-IN')}`, 'Shares per session'],
        ['Sessions', rows.length.toLocaleString('en-IN'), name]
      ];
      $('stock-kpis').innerHTML = kpis.map(([label,value,detail])=>`<div class="kpi"><div class="kpi-label">${label}</div><div class="kpi-value">${value}</div><div class="kpi-detail">${detail}</div></div>`).join('');
    }
    if (STOCK_DATA.length) {
      const allDates = STOCK_DATA.flatMap((item)=>item.rows.map((row)=>row.date)).sort();
      $('stock-from').value = allDates[0] || ''; $('stock-to').value = allDates[allDates.length-1] || '';
      stockSelect.addEventListener('change', updateStock); $('stock-from').addEventListener('change', updateStock); $('stock-to').addEventListener('change', updateStock); updateStock();
    }
    const companySelect = $('financial-company'), basisSelect = $('financial-basis'), metricSelect = $('financial-metric');
    FINANCIAL_COMPANIES.forEach((name)=>{const option=document.createElement('option');option.value=name;option.textContent=name;companySelect.appendChild(option);});
    [...new Set(FINANCIAL_DATA.map((row)=>row.basis || 'Not stated'))].sort().forEach((basis)=>{const option=document.createElement('option');option.value=basis;option.textContent=basis;basisSelect.appendChild(option);});
    function updateFinancials() {
      const company = companySelect.value, basis = basisSelect.value, metric = metricSelect.value;
      const rows = FINANCIAL_DATA.filter((row)=>row.company_name===company && (basis==='All' || row.basis===basis) && row[metric]!=null).sort((a,b)=>a.quarter_end.localeCompare(b.quarter_end));
      const groups = {};
      rows.forEach((row)=>{const key=row.basis||'Not stated';(groups[key] ||= {x:[],y:[],name:key,type:'scatter',mode:'lines+markers'}).x.push(row.quarter_end);groups[key].y.push(row[metric]);});
      Plotly.react('financial-chart', Object.values(groups), {margin:{l:65,r:20,t:15,b:55},xaxis:{title:'Quarter end'},yaxis:{title:metric.includes('pct')?'Percent':'INR'},hovermode:'x unified',template:'plotly_white',legend:{orientation:'h',y:-.25}}, {responsive:true,displaylogo:false});
      const companyRows = FINANCIAL_DATA.filter((row)=>row.company_name===company);
      const values = (column)=>companyRows.filter((row)=>row[column]!=null).length;
      const quarters = [...new Set(companyRows.map((row)=>row.quarter_end))].sort();
      const bases = [...new Set(companyRows.map((row)=>row.basis||'Not stated'))].join(', ');
      $('financial-summary').innerHTML = [
        ['Available quarters',quarters.length,`${quarters[0]||'—'} to ${quarters[quarters.length-1]||'—'}`],
        ['Reporting bases',bases||'—','Kept as separate labels'],
        ['Revenue values',`${values('revenue_inr')} / ${companyRows.length}`,'Reported rows'],
        ['Net profit values',`${values('net_profit_inr')} / ${companyRows.length}`,'Reported rows'],
        ['EBITDA values',`${values('ebitda_inr')} / ${companyRows.length}`,'Reported rows']
      ].map(([label,value,detail])=>`<div class="kpi"><div class="kpi-label">${label}</div><div class="kpi-value">${value}</div><div class="kpi-detail">${detail}</div></div>`).join('');
      $('financial-chart-title').textContent = `${company} · ${metric.replaceAll('_',' ')}`;
    }
    companySelect.addEventListener('change',updateFinancials); basisSelect.addEventListener('change',updateFinancials); metricSelect.addEventListener('change',updateFinancials); if(FINANCIAL_COMPANIES.length) updateFinancials();

    const riskSelect = $('risk-symbols');
    const riskChoices = STOCK_DATA.filter((item)=>item.series==='EQ');
    riskChoices.forEach((item,index)=>{const option=document.createElement('option');option.value=item.key;option.textContent=item.symbol;if(index<5)option.selected=true;riskSelect.appendChild(option);});
    function rank(values) { const order=values.map((v,i)=>[v,i]).sort((a,b)=>a[0]-b[0]);const ranks=Array(values.length);for(let i=0;i<order.length;){let j=i+1;while(j<order.length&&order[j][0]===order[i][0])j++;const avg=(i+j-1)/2+1;for(let k=i;k<j;k++)ranks[order[k][1]]=avg;i=j;}return ranks; }
    function pearson(a,b) { const n=a.length;if(n<2)return null;const ma=a.reduce((x,y)=>x+y,0)/n,mb=b.reduce((x,y)=>x+y,0)/n;let num=0,da=0,db=0;for(let i=0;i<n;i++){const x=a[i]-ma,y=b[i]-mb;num+=x*y;da+=x*x;db+=y*y;}return da&&db?num/Math.sqrt(da*db):null; }
    function returnMaps(item,frequency) {
      const rows=item.rows;const map=new Map();
      if(frequency==='daily'){rows.forEach((row)=>{if(row.return!=null)map.set(row.date,row.return);});return map;}
      const monthLast=new Map();rows.forEach((row)=>monthLast.set(row.date.slice(0,7),row.close));let prev=null;
      [...monthLast.entries()].sort((a,b)=>a[0].localeCompare(b[0])).forEach(([month,close])=>{if(prev!=null&&prev!==0)map.set(month,close/prev-1);prev=close;});return map;
    }
    function updateRisk() {
      const selected=[...riskSelect.selectedOptions].map((option)=>STOCK_DATA.find((item)=>item.key===option.value)).filter(Boolean).slice(0,8);
      const freq=$('risk-frequency').value, method=$('risk-method').value;
      if(selected.length<2){$('risk-overlap').textContent='Choose at least two symbols.';return;}
      const maps=selected.map((item)=>returnMaps(item,freq));
      const dates=[...maps[0].keys()].filter((date)=>maps.every((map)=>map.has(date))).sort();
      $('risk-overlap').textContent=`${dates.length.toLocaleString('en-IN')} complete-case ${freq} observations shared by ${selected.map((item)=>item.symbol).join(', ')}. At least 30 aligned observations are required.`;
      const methodFn=(a,b)=>method==='spearman'?pearson(rank(a),rank(b)):pearson(a,b);
      if(dates.length<30){['risk-correlation','risk-scatter','risk-cumulative','risk-volatility'].forEach((id)=>Plotly.purge(id));return;}
      const values=maps.map((map)=>dates.map((date)=>map.get(date)));
      const z=values.map((a)=>values.map((b)=>methodFn(a,b)));
      Plotly.react('risk-correlation',[{z,x:selected.map((item)=>item.symbol),y:selected.map((item)=>item.symbol),type:'heatmap',zmin:-1,zmax:1,colorscale:'RdBu',reversescale:true,texttemplate:'%{z:.2f}',hovertemplate:'%{x} / %{y}: %{z:.3f}<extra></extra>'}],{margin:{l:100,r:20,t:10,b:70},template:'plotly_white'}, {responsive:true,displaylogo:false});
      const x=values[0],y=values[1];Plotly.react('risk-scatter',[{x,y,mode:'markers',type:'scatter',marker:{color:'#0B8066',opacity:.55,size:5},text:dates,hovertemplate:'%{text}<br>x %{x:.2%}<br>y %{y:.2%}<extra></extra>'}],{xaxis:{title:`${selected[0].symbol} return`},yaxis:{title:`${selected[1].symbol} return`},margin:{l:60,r:20,t:10,b:55},template:'plotly_white'}, {responsive:true,displaylogo:false});
      const lines=values.map((series,index)=>{let total=1;const y=series.map((ret)=>{total*=1+ret;return total-1;});return{x:dates,y,name:selected[index].symbol,type:'scatter',mode:'lines'};});
      Plotly.react('risk-cumulative',lines,{xaxis:{title:freq==='daily'?'Trading date':'Month'},yaxis:{title:'Cumulative price return'},hovermode:'x unified',margin:{l:65,r:20,t:10,b:45},template:'plotly_white'}, {responsive:true,displaylogo:false});
      const vols=selected.map((item)=>STOCK_STATS.find((row)=>row.symbol===item.symbol)).filter(Boolean);
      Plotly.react('risk-volatility',[{x:vols.map((row)=>row.annualized_volatility),y:vols.map((row)=>row.symbol),type:'bar',orientation:'h',marker:{color:'#5974B8'}}],{xaxis:{title:'Daily stdev × √252'},margin:{l:90,r:20,t:10,b:45},template:'plotly_white'}, {responsive:true,displaylogo:false});
    }
    riskSelect.addEventListener('change',updateRisk);$('risk-frequency').addEventListener('change',updateRisk);$('risk-method').addEventListener('change',updateRisk);updateRisk();
    </script>"""

    html = f"""<!doctype html>
    <html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>NSE Market Atlas</title>
    <style>
    :root{{--ink:{INK};--muted:{MUTED};--green:{GREEN};--line:#e6ece8;--canvas:#f4f7f5;--panel:#fff;}}
    *{{box-sizing:border-box}} body{{margin:0;background:var(--canvas);color:var(--ink);font:15px/1.5 Inter,"Segoe UI",Arial,sans-serif}} .shell{{max-width:1500px;margin:auto;padding:28px 34px 56px}}
    header{{display:flex;justify-content:space-between;align-items:center;gap:22px;margin-bottom:24px}} .brand{{display:flex;align-items:center;gap:14px}} .brand-mark{{width:46px;height:46px;border-radius:14px;background:#e2f3ed;color:var(--green);display:grid;place-items:center;font-size:23px;font-weight:800}} .brand h1{{font-size:20px;margin:0;letter-spacing:-.03em}} .brand p{{margin:2px 0 0;color:var(--muted);font-size:13px}} .coverage{{color:var(--muted);font-size:13px;text-align:right}}
    nav{{display:flex;gap:7px;flex-wrap:wrap;margin:0 0 24px;border-bottom:1px solid var(--line);padding-bottom:13px}} .nav-link{{border:0;background:transparent;color:#61716b;padding:10px 14px;border-radius:10px;font-weight:650;cursor:pointer}} .nav-link:hover,.nav-link.active{{background:#e3f1eb;color:var(--green)}}
    .page{{display:none}} .page.active{{display:block}} .page-head{{display:flex;justify-content:space-between;align-items:flex-end;gap:15px;margin:8px 0 22px}} .eyebrow{{font-size:11px;font-weight:800;letter-spacing:.15em;color:var(--green);margin-bottom:6px}} h1,h2,h3,p{{margin-top:0}} .page-head h1{{font-size:31px;letter-spacing:-.045em;margin:0 0 5px}} .page-head p{{margin:0;color:var(--muted)}} h2{{font-size:17px;letter-spacing:-.02em;margin:0 0 8px}} h3{{font-size:14px;margin:18px 0 8px}} .subtle{{color:var(--muted);font-size:13px;margin:0 0 8px}} .pill{{background:#e3f1eb;color:var(--green);border-radius:100px;padding:7px 11px;font-size:12px;font-weight:700;white-space:nowrap}}
    .kpis{{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin:0 0 18px}} .kpi{{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:16px 18px;min-width:0}} .kpi-label{{font-size:12px;color:var(--muted);font-weight:650}} .kpi-value{{font-size:22px;line-height:1.25;font-weight:760;letter-spacing:-.03em;margin:6px 0 3px;overflow-wrap:anywhere}} .kpi-detail{{font-size:11px;color:var(--muted)}}
    .grid{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:15px}} .panel{{background:var(--panel);border:1px solid var(--line);border-radius:16px;padding:18px;min-width:0;overflow:hidden}} .panel.wide{{grid-column:1/-1}} .note{{margin:16px 0 4px;padding:13px 16px;background:#edf3ef;border-radius:12px;color:#52645d;font-size:13px}} .controls{{display:flex;gap:14px;flex-wrap:wrap;margin:0 0 16px;padding:14px;background:#fff;border:1px solid var(--line);border-radius:14px}} label{{display:flex;flex-direction:column;gap:6px;color:#596a63;font-size:12px;font-weight:700;min-width:170px}} select,input{{font:inherit;color:var(--ink);border:1px solid #d8e1dc;border-radius:9px;background:#fff;padding:9px 10px;min-width:185px}} select[multiple]{{min-width:220px}} .data-table{{border-collapse:collapse;width:100%;font-size:12px;margin-top:8px}} .data-table th,.data-table td{{border-bottom:1px solid var(--line);padding:8px 9px;text-align:left;vertical-align:top}} .data-table th{{font-size:11px;color:var(--muted);font-weight:750;background:#f8faf8}} .data-table tr:last-child td{{border-bottom:0}} ul{{padding-left:20px;color:#52645d}} li{{margin:7px 0}} footer{{margin-top:28px;padding-top:18px;border-top:1px solid var(--line);font-size:12px;color:var(--muted)}} a{{color:var(--green)}}
    @media(min-width:1100px){{.kpis{{grid-template-columns:repeat(6,minmax(0,1fr))}}}} @media(max-width:760px){{.shell{{padding:18px 12px 36px}}header,.page-head{{align-items:flex-start;flex-direction:column}}.coverage{{text-align:left}}.grid{{grid-template-columns:1fr}}.panel.wide{{grid-column:auto}}.kpis{{grid-template-columns:repeat(2,minmax(0,1fr))}}.nav-link{{padding:8px 10px;font-size:12px}}}}
    </style></head><body><div class="shell"><header><div class="brand"><div class="brand-mark">N</div><div><h1>NSE Market Atlas</h1><p>Historical market analytics · Spark-curated data</p></div></div><div class="coverage">Data coverage<br><b>{date_coverage}</b></div></header>
    <nav aria-label="Dashboard pages">{nav_html}</nav>{all_pages}
    <footer>Data: <a href="https://huggingface.co/datasets/tejhq/indian-markets" target="_blank" rel="noreferrer">TejHQ / NSE historical market data</a>; official company reference: NSE equity list; quarterly results: supplied Fliar BI sample. <a href="https://www.nseindia.com/all-reports" target="_blank" rel="noreferrer">NSE reports</a>. Local report generated {datetime.now().astimezone().strftime('%d %b %Y %H:%M %Z')}. Historical descriptive analytics only.</footer></div>
    {inline_data}{interactivity}</body></html>"""
    REPORT_PATH.write_text(html, encoding="utf-8")
    print(f"Dashboard report: {REPORT_PATH}")
    print(f"Self-contained HTML size: {REPORT_PATH.stat().st_size / 1_000_000:.1f} MB")
    print(f"Reference audit: {PROCESSED / 'reference_quality_report.json'}")
    return REPORT_PATH


if __name__ == "__main__":
    build_report()
