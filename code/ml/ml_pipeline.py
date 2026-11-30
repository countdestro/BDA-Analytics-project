"""Machine Learning pipeline for NSE Big Data Analytics.

Three ML tasks — all computed with Spark MLlib and scikit-learn,
outputs persisted as Parquet / CSV under dataset/processed/ml_output/:

1.  Stock Clustering (Spark MLlib KMeans)
    Features: annualised_volatility, period_price_return, average_volume
    Groups stocks into K=5 risk/return clusters so users can compare
    peers and spot outliers inside each cluster.

2.  Volatility Anomaly Detection (Spark SQL Z-score + IQR flagging)
    Marks each daily observation as anomalous when its daily_return_pct
    deviates more than 3 σ from the stock's rolling mean, or when the
    absolute return exceeds the stock's IQR fence.  No external model
    needed: Spark Window functions do all the heavy lifting.

3.  Return-Direction Prediction (scikit-learn RandomForestClassifier)
    Featurises each trading day with 5-day / 20-day rolling return and
    volume z-score, trains on all years up to the last full calendar year,
    and evaluates on the most recent year.  Per-symbol results (accuracy,
    precision, recall, AUC) are written to ml_direction_predictions.csv.

Run:
    python code/ml/ml_pipeline.py
or call run_ml_pipeline() from main.py / the ETL runner.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

import numpy as np
import pandas as pd

PROJECT_DIR = Path(__file__).resolve().parents[2]
SPARK_OUTPUT = PROJECT_DIR / "dataset" / "processed" / "spark_output"
ML_OUTPUT = PROJECT_DIR / "dataset" / "processed" / "ml_output"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _get_spark(app: str = "NSE-ML"):
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder.appName(app)
        .master("local[*]")
        .config("spark.driver.memory", "6g")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def _parquet_exists(name: str) -> bool:
    p = SPARK_OUTPUT / name
    return p.exists() and any(p.rglob("*.parquet"))


# ---------------------------------------------------------------------------
# Task 1: Stock Clustering (Spark MLlib KMeans)
# ---------------------------------------------------------------------------

def run_stock_clustering(spark, k: int = 5) -> pd.DataFrame:
    """Cluster stocks by risk/return profile using KMeans (Spark MLlib).

    Features
    --------
    - annualized_volatility   (risk)
    - period_price_return     (return)
    - log1p(average_volume)   (liquidity)

    Returns
    -------
    DataFrame with columns: symbol, series, cluster, + feature columns
    """
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.sql import functions as F

    print("[ML] Task 1 — Stock Clustering (KMeans, k={})".format(k))

    stock = spark.read.parquet((SPARK_OUTPUT / "stock_summary").as_posix())

    # Keep EQ series only (largest, most consistent universe)
    eq = (stock.filter(F.col("series") == "EQ")
               .filter(F.col("trading_days") >= 252)   # at least 1 year of data
               .filter(F.col("annualized_volatility").isNotNull())
               .filter(F.col("period_price_return").isNotNull())
               .filter(F.col("average_volume").isNotNull())
               .withColumn("log_avg_volume", F.log1p(F.col("average_volume"))))

    feature_cols = ["annualized_volatility", "period_price_return", "log_avg_volume"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features_raw")
    scaler = StandardScaler(inputCol="features_raw", outputCol="features",
                            withMean=True, withStd=True)

    assembled = assembler.transform(eq)
    scaler_model = scaler.fit(assembled)
    scaled = scaler_model.transform(assembled)

    kmeans = KMeans(k=k, seed=42, featuresCol="features", predictionCol="cluster",
                    maxIter=20)
    model = kmeans.fit(scaled)
    clustered = model.transform(scaled)

    # Collect centroid info
    centers = model.clusterCenters()
    centroid_df = pd.DataFrame(centers, columns=["ann_vol_scaled", "return_scaled", "vol_scaled"])
    centroid_df.index.name = "cluster"
    centroid_df = centroid_df.reset_index()

    # Build result
    result = (clustered
              .select("symbol", "series", "cluster",
                      "annualized_volatility", "period_price_return",
                      "average_volume", "log_avg_volume",
                      "trading_days", "latest_close",
                      "daily_volatility", "average_turnover")
              .toPandas())

    ML_OUTPUT.mkdir(parents=True, exist_ok=True)
    result.to_parquet(ML_OUTPUT / "stock_clusters.parquet", index=False)
    centroid_df.to_csv(ML_OUTPUT / "cluster_centroids.csv", index=False)

    # Cluster labels: order by median annualized_volatility
    label_map = (result.groupby("cluster")["annualized_volatility"]
                       .median()
                       .sort_values()
                       .reset_index()
                       .assign(label=["Low Volatility", "Moderate-Low",
                                      "Moderate", "Moderate-High",
                                      "High Volatility"][:k]))
    label_map = dict(zip(label_map["cluster"], label_map["label"]))
    result["cluster_label"] = result["cluster"].map(label_map)
    result.to_parquet(ML_OUTPUT / "stock_clusters.parquet", index=False)

    print(f"[ML]   Clustered {len(result)} stocks into {k} groups")
    return result


# ---------------------------------------------------------------------------
# Task 2: Volatility Anomaly Detection (Spark Window Z-score)
# ---------------------------------------------------------------------------

def run_anomaly_detection(spark, z_threshold: float = 3.0) -> pd.DataFrame:
    """Flag daily observations with anomalous returns using z-score and IQR.

    Uses Spark Window functions — no external model dependency.
    Returns a DataFrame of anomalous rows with their z-scores.
    """
    from pyspark.sql import Window, functions as F

    print("[ML] Task 2 — Anomaly Detection (z-score threshold={})".format(z_threshold))

    prices_path = SPARK_OUTPUT / "prices_clean"
    dataset = spark.read.parquet(prices_path.as_posix())

    # Focus on EQ series with valid returns
    df = (dataset.filter(F.col("series") == "EQ")
                 .filter(F.col("daily_return").isNotNull()))

    # Per-symbol rolling statistics (all history as the reference window)
    sym_window = Window.partitionBy("symbol", "series")

    df = (df.withColumn("sym_mean_return", F.avg("daily_return").over(sym_window))
            .withColumn("sym_std_return", F.stddev_samp("daily_return").over(sym_window))
            .withColumn("z_score", F.when(F.col("sym_std_return") > 0,
                                          (F.col("daily_return") - F.col("sym_mean_return"))
                                          / F.col("sym_std_return"))
                                    .otherwise(F.lit(0.0))))

    # IQR-based fence
    q1 = df.approxQuantile("daily_return", [0.25], 0.01)[0]
    q3 = df.approxQuantile("daily_return", [0.75], 0.01)[0]
    iqr = q3 - q1
    lower_fence = q1 - 1.5 * iqr
    upper_fence = q3 + 1.5 * iqr

    anomalies = (df.withColumn("is_anomaly_zscore",
                                F.abs(F.col("z_score")) > z_threshold)
                   .withColumn("is_anomaly_iqr",
                                (F.col("daily_return") < lower_fence) |
                                (F.col("daily_return") > upper_fence))
                   .withColumn("is_anomaly",
                                F.col("is_anomaly_zscore") | F.col("is_anomaly_iqr"))
                   .filter(F.col("is_anomaly")))

    result = (anomalies
              .select("date", "symbol", "series", "close", "daily_return",
                      "daily_return_pct", "z_score", "volume",
                      "is_anomaly_zscore", "is_anomaly_iqr", "year")
              .orderBy(F.desc("date"))
              .limit(50000)       # keep the most recent anomalies
              .toPandas())

    ML_OUTPUT.mkdir(parents=True, exist_ok=True)
    result.to_parquet(ML_OUTPUT / "anomalies.parquet", index=False)
    print(f"[ML]   Detected {len(result):,} anomalous observations")

    # Summary stats
    summary = {
        "total_anomalies": int(len(result)),
        "z_threshold": z_threshold,
        "iqr_lower_fence": round(float(lower_fence), 6),
        "iqr_upper_fence": round(float(upper_fence), 6),
        "unique_symbols_flagged": int(result["symbol"].nunique()),
        "top_anomaly_dates": result.groupby("date")["symbol"].count().sort_values(ascending=False).head(5).to_dict()
    }
    (ML_OUTPUT / "anomaly_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    return result


# ---------------------------------------------------------------------------
# Task 3: Return Direction Prediction (scikit-learn RandomForest)
# ---------------------------------------------------------------------------

def run_direction_prediction(top_n: int = 20) -> pd.DataFrame:
    """Predict next-day price direction (up/down) for top-N liquid stocks.

    Features
    --------
    - return_5d  : 5-day rolling mean return (momentum)
    - return_20d : 20-day rolling mean return (trend)
    - vol_z      : volume z-score within trailing 20-day window
    - volatility_5d : 5-day rolling std of daily returns

    Train / Test split
    ------------------
    Train on all history up to the latest full calendar year minus 1.
    Test on the most recent complete year.
    """
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.metrics import accuracy_score, roc_auc_score, precision_score, recall_score
    from sklearn.preprocessing import StandardScaler
    import pyarrow.dataset as ds

    print(f"[ML] Task 3 — Return Direction Prediction (top {top_n} symbols by volume)")

    prices_path = SPARK_OUTPUT / "prices_clean"
    if not prices_path.exists():
        print("[ML]   prices_clean not found — skipping direction prediction")
        return pd.DataFrame()

    # Read top-N symbols by total volume from stock_summary
    stock = pd.read_parquet(SPARK_OUTPUT / "stock_summary")
    top_symbols = (stock[stock["series"] == "EQ"]
                       .sort_values("total_volume", ascending=False)
                       .head(top_n)["symbol"].tolist())

    dataset = ds.dataset(prices_path, format="parquet", partitioning="hive")
    filt = ds.field("symbol").isin(top_symbols)
    cols = ["date", "symbol", "close", "daily_return", "volume", "year"]
    prices = dataset.to_table(columns=cols, filter=filt).to_pandas()
    prices["date"] = pd.to_datetime(prices["date"])
    prices = prices.sort_values(["symbol", "date"])

    all_results = []

    for sym, grp in prices.groupby("symbol"):
        grp = grp.sort_values("date").copy()
        if len(grp) < 300:
            continue

        # Feature engineering
        grp["return_5d"] = grp["daily_return"].rolling(5).mean()
        grp["return_20d"] = grp["daily_return"].rolling(20).mean()
        grp["volatility_5d"] = grp["daily_return"].rolling(5).std()
        vol_roll_mean = grp["volume"].rolling(20).mean()
        vol_roll_std = grp["volume"].rolling(20).std()
        grp["vol_z"] = np.where(vol_roll_std > 0,
                                (grp["volume"] - vol_roll_mean) / vol_roll_std, 0.0)

        # Target: 1 = tomorrow's return > 0, else 0
        grp["target"] = (grp["daily_return"].shift(-1) > 0).astype(int)

        feature_cols = ["return_5d", "return_20d", "volatility_5d", "vol_z"]
        grp = grp.dropna(subset=feature_cols + ["target"])

        # Train / test split by year
        all_years = sorted(grp["year"].unique())
        if len(all_years) < 2:
            continue
        test_year = all_years[-1]
        train = grp[grp["year"] < test_year]
        test = grp[grp["year"] == test_year]
        if len(train) < 100 or len(test) < 30:
            continue

        X_train = train[feature_cols].values
        y_train = train["target"].values
        X_test = test[feature_cols].values
        y_test = test["target"].values

        scaler = StandardScaler()
        X_train = scaler.fit_transform(X_train)
        X_test = scaler.transform(X_test)

        rf = RandomForestClassifier(n_estimators=100, max_depth=6,
                                     random_state=42, n_jobs=-1)
        rf.fit(X_train, y_train)
        y_pred = rf.predict(X_test)
        y_proba = rf.predict_proba(X_test)[:, 1]

        acc = accuracy_score(y_test, y_pred)
        try:
            auc = roc_auc_score(y_test, y_proba)
        except Exception:
            auc = float("nan")
        prec = precision_score(y_test, y_pred, zero_division=0)
        rec = recall_score(y_test, y_pred, zero_division=0)

        # Feature importances
        fi = dict(zip(feature_cols, rf.feature_importances_.round(4)))

        all_results.append({
            "symbol": sym,
            "train_samples": len(train),
            "test_year": int(test_year),
            "test_samples": len(test),
            "accuracy": round(acc, 4),
            "auc": round(auc, 4),
            "precision": round(prec, 4),
            "recall": round(rec, 4),
            **{f"fi_{k}": v for k, v in fi.items()},
        })

    result = pd.DataFrame(all_results).sort_values("auc", ascending=False)
    ML_OUTPUT.mkdir(parents=True, exist_ok=True)
    result.to_csv(ML_OUTPUT / "ml_direction_predictions.csv", index=False)
    print(f"[ML]   Trained / evaluated on {len(result)} symbols")
    return result


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------

def run_ml_pipeline() -> None:
    """Run all three ML tasks and write outputs to dataset/processed/ml_output/."""
    t0 = time.perf_counter()
    print("\n" + "=" * 60)
    print("NSE ML PIPELINE — starting")
    print("=" * 60)

    if not _parquet_exists("stock_summary"):
        print("[ML] ERROR: Run the Spark ETL first (nse_spark_analysis.py).")
        return

    ML_OUTPUT.mkdir(parents=True, exist_ok=True)

    spark = _get_spark()
    spark.sparkContext.setLogLevel("WARN")

    try:
        clusters = run_stock_clustering(spark)
        anomalies = run_anomaly_detection(spark)
    finally:
        spark.stop()

    predictions = run_direction_prediction()

    elapsed = round(time.perf_counter() - t0, 1)
    summary = {
        "stocks_clustered": int(len(clusters)),
        "anomalies_detected": int(len(anomalies)),
        "symbols_predicted": int(len(predictions)),
        "elapsed_seconds": elapsed,
    }
    (ML_OUTPUT / "ml_run_summary.json").write_text(
        json.dumps(summary, indent=2, default=str))

    print("\n" + "=" * 60)
    print("NSE ML PIPELINE — completed in {:.1f}s".format(elapsed))
    print(json.dumps(summary, indent=2))
    print("Outputs at:", ML_OUTPUT)
    print("=" * 60)


if __name__ == "__main__":
    run_ml_pipeline()
