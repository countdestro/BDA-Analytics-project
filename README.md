# NSE Big Data Analytics Platform

Reproducible PySpark ETL, an offline interactive analytics report, optional ML analyses, and a single-node Hadoop/HDFS learning setup for the supplied NSE daily price history.

The project processes 7.34 million daily observations from 2010–2026. Spark runs locally on Windows for the main ETL. The HDFS exercise uses one Ubuntu WSL2 machine with one NameNode and one DataNode; it demonstrates Spark reads and writes through HDFS, not multi-machine scale.

## Environment

- Python compatible with PySpark 4.3.0 and Java 21 on Windows (the completed ETL run used Python 3.15.2).
- PySpark 4.3.0, PyArrow, pandas, Plotly and scikit-learn (see `requirements.txt`).
- Raw market data under `dataset/raw/nse/` as yearly Parquet files.
- Official NSE equity list and quarterly financial sample under `dataset/raw/company_master/`.

Create the Windows environment from the project root:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Run the pipeline and report

```powershell
PowerShell -ExecutionPolicy Bypass -File .\run_project.ps1 etl
```

The ETL reads the immutable raw files, validates required keys and OHLC values, flags duplicate `(date, symbol, series)` observations, preserves zero-volume observations, derives unadjusted daily returns, and writes partitioned Parquet and summaries. The command then builds `dataset/processed/dashboard_report.html` and the reference audit files.

To rebuild the report from existing curated outputs without rerunning Spark:

```powershell
.\.venv\Scripts\python.exe code\dashboard\build_report.py
PowerShell -ExecutionPolicy Bypass -File .\run_project.ps1 report
```

The standalone report works offline and has six pages: Market Overview, Stock Explorer, Market Trends, Company Fundamentals, Correlation & Risk, and Data Quality & Pipeline. The Stock Explorer and risk comparison include the 20 EQ symbols with the highest cumulative traded volume and at least 252 observed sessions. Market summaries use the full curated universe. Financial data is filtered by company and basis; it is not joined to stock prices.

ETL outputs are written to `dataset/processed/spark_output/`:

- `prices_clean/`: validated observations with daily returns, partitioned by year.
- `stock_summary/`, `yearly_summary/`, `monthly_summary/`, `daily_market_summary/`: curated Spark tables.
- `spark_sql_year_series/`: Spark SQL aggregation output.
- `quality_report.json`: validation counts, row totals, local Spark mode and elapsed time.

The report build creates `reference_quality_report.json`, `company_master_comparison.csv`, `duplicate_isins.csv`, `financial_results_clean.csv`, and `company_financial_mapping_candidates.csv` in `dataset/processed/`. Exact company-name candidates are marked `NEEDS_REVIEW`; no price join is enabled.

Measured ETL results, calculation checks, HDFS/YARN integration and project limitations are documented in [docs/final_project_report.md](docs/final_project_report.md).

Prices and turnover units follow the supplied [TejHQ NSE dataset documentation](https://huggingface.co/datasets/tejhq/indian-markets): prices are INR, volume is shares, and turnover is INR. Returns use unadjusted closes; annualized volatility uses daily return standard deviation multiplied by √252. NSE daily reports describe security-wise total traded value in their [market data documentation](https://www.nseindia.com/all-reports).

## Optional ML analyses

After ETL, run:

```powershell
PowerShell -ExecutionPolicy Bypass -File .\run_project.ps1 ml
```

The ML script writes stock clusters, return anomalies and per-symbol return-direction metrics under `dataset/processed/ml_output/`. It then refreshes the report. These are exploratory historical analyses and do not predict future performance reliably or provide investment advice.

## Hadoop / HDFS integration in WSL2

Ubuntu WSL2 is used so the Hadoop daemons run on Linux. Install Java 17 and the Python venv tools once in Ubuntu:

```bash
sudo apt-get update
sudo apt-get install -y openjdk-17-jdk-headless python3-venv curl ca-certificates
```

Then, from the project folder in Ubuntu, download the official Hadoop 3.5.0 binary, verify its SHA-512 checksum, create a PySpark environment and run a one-file HDFS integration:

```bash
cd "/mnt/c/Users/Karthik B V/Downloads/BDA"
bash scripts/setup_hadoop_wsl.sh
bash scripts/run_hdfs_wsl.sh integrate
bash scripts/run_hdfs_wsl.sh integrate-yarn
```

The local integration uploads one 2026 raw Parquet file (or the latest available year) to HDFS, reads it with Spark local mode, writes a per-series summary back to HDFS, reads the result again, and records `dataset/processed/hdfs_integration_report.json`. The YARN integration repeats the Spark read/write job through the single-node YARN scheduler and records `dataset/processed/hdfs_integration_yarn_report.json`. HDFS storage uses replication factor 1 on this single machine.

Manage the local services with `bash scripts/run_hdfs_wsl.sh start`, `status`, `start-yarn`, `stop-yarn`, or `stop`. The HDFS and YARN web interfaces bind to localhost. The HDFS metadata and blocks remain under the Ubuntu home directory at `~/.local/share/bda-hadoop/` after the daemons stop.

The HDFS configuration is intentionally a local learning setup. It does not configure Kerberos, high availability, multi-node replication or production security. Do not expose its web interfaces beyond the local machine.

## Data and methodology limits

- The official NSE company master is a current snapshot, so older symbols can be absent because of delisting or symbol changes.
- Company name candidates are not reviewed mappings. Financial basis is kept explicit, including “Not stated.”
- Daily returns use unadjusted prices and can reflect corporate actions.
- Volume and turnover are activity proxies; bid-ask spread and order-book depth are absent.
- Local Spark and single-node HDFS demonstrate the APIs and storage flow, not distributed performance.
- Quarterly financial data is a supplied sample with uneven coverage and substantial missing values.

The project blueprint and implementation handover are in `NSE_Big_Data_Analytics_Project_Blueprint.md`.
