# NSE Big Data Analytics Platform

## Project outcome

The project now has a reproducible local PySpark pipeline, curated Parquet tables, a self-contained six-page interactive report, reference-data audits, and a verified single-node HDFS/Spark/YARN learning path. The main NSE pipeline ran on Spark 4.3.0 in `local[*]` on Windows. HDFS and YARN ran as single-node services in Ubuntu WSL2. These runs demonstrate the interfaces and data flow; they are not multi-machine performance evidence.

## Data and processing results

The input contains 17 year-partitioned NSE Parquet files from 2010–2026. The latest run read 7,342,169 observations (195,534,222 input bytes) and retained all 7,342,169 rows. The recorded ETL report found zero invalid keys, unsupported series, invalid prices, negative volume/turnover/trade counts, OHLC inconsistencies, duplicate keys or zero-volume rows. The validation logic retains zero-volume observations if present.

The run completed in 243.31 seconds on Windows 11, using Spark 4.3.0 `local[*]`, 16 reported logical CPUs, a 6 GB driver-memory setting and 12 shuffle partitions. The ETL wrote 238 Parquet files totaling 405,611,496 bytes. The cleaned price table is partitioned by year and contains 12 Spark input partitions for this run. The timed ETL includes the curated Parquet writes, quality counts and Spark SQL output write; the separate HTML report generation is not included.

Curated outputs include `prices_clean`, `stock_summary`, `yearly_summary`, `monthly_summary`, `daily_market_summary`, `spark_sql_year_series` and `quality_report.json`, under `dataset/processed/spark_output/`.

## Spark SQL execution plan

The pipeline produced `dataset/processed/spark_output/prices_execution_plan.txt` for a year-filtered aggregation (`year >= 2026`). The inspected physical plan includes a partition filter on `year`, confirming partition pruning. Creating the plan in a separate Spark session took 6.76 seconds; this is a plan-generation check, not a query benchmark.

## Calculation check

A manual calculation on the 4,179 RELIANCE EQ observations from 2010-01-04 to 2026-11-05 matched the stored daily returns exactly. The first-to-last unadjusted-close price return matched at 0.2211994421. Annualized volatility calculated as sample standard deviation of daily returns multiplied by √252 differed from the stored summary by approximately 1.7×10⁻¹⁶, consistent with floating-point precision.

## Reference and financial coverage

The official current NSE master has 2,627 rows, 2,627 distinct symbols and 2,627 distinct non-empty ISINs; the audit found no duplicate ISIN groups. The secondary master has 2,384 rows: 2,370 symbols overlap with the official list, 257 official symbols are absent from the secondary list, and 14 secondary symbols are absent from the official list. The historical price data contains 1,804 symbol strings outside the current official snapshot; these can include delisted or renamed listings and are not treated as cleaning failures.

The quarterly sample contains 8,039 rows for 1,136 companies. Reporting basis is not stated in 4,317 rows; revenue is missing in 2,092, net profit in 725 and EBITDA in 6,406. There are no duplicate rows on company, quarter-end and basis in the cleaned sample. Exact normalized company-name comparison produced 515 candidate NSE matches (45.3%), 621 unmatched company names and no ambiguous names. All 515 candidates remain marked for manual review. No company-to-price join is enabled, and standalone, consolidated and unstated-basis results remain separate.

The report builder writes the audit artifacts under `dataset/processed/`: `reference_quality_report.json`, `company_master_comparison.csv`, `duplicate_isins.csv`, `financial_results_clean.csv` and `company_financial_mapping_candidates.csv`.

## Interactive report

`dataset/processed/dashboard_report.html` is a self-contained, offline report with six sections:

- Market Overview: coverage KPIs, volume trends, series mix and active symbols.
- Stock Explorer: close, daily return and volume charts with symbol and date controls.
- Market Trends: activity, turnover, return distribution, observed return extremes, volatility and seasonality.
- Company Fundamentals: company, basis and metric controls, quarterly history and coverage context.
- Correlation & Risk: selectable EQ symbols, daily or monthly frequency, Pearson or Spearman correlation, scatter, cumulative price returns and volatility.
- Data Quality & Pipeline: ETL results, reference audits, financial missingness, storage facts and HDFS/YARN run status.

The stock and risk controls use a documented shortlist of the 20 highest cumulative-volume EQ symbols with at least 252 sessions. Market summary charts use the full curated universe. Price returns use unadjusted closes and should not be read as total returns.

## HDFS and YARN integration

Hadoop 3.5.0 and Java 17 were installed in Ubuntu WSL2. The local HDFS configuration uses one NameNode, one DataNode and replication factor 1. One 2026 source file (16,359,068 bytes) was uploaded to `/bda/raw/nse/year=2026/nse_2026.parquet`. Spark 4.3.0 read 567,025 rows from HDFS, wrote a three-row summary by series to HDFS, and read the summary back. The local-mode example took 12.2 seconds. `hdfs fsck` reported the source file and its single block healthy, with one live DataNode and no missing or corrupt blocks.

The same HDFS read/write job also ran through the single-node YARN scheduler. One NodeManager registered as `localhost`; the Spark YARN job completed in 32.0 seconds and produced the same 567,025 input rows and three summary rows. These times include service and job setup and are not a controlled comparison. Both run records are in `dataset/processed/hdfs_integration_report.json` and `hdfs_integration_yarn_report.json`.

Hadoop 3.5.0’s official binary and SHA-512 file are downloaded by `scripts/setup_hadoop_wsl.sh`; the project’s XML configuration and lifecycle commands are under `config/hadoop/` and `scripts/run_hdfs_wsl.sh`. The WSL state files remain under `~/.local/share/bda-hadoop/` after the services stop.

## Reproduction

From Windows PowerShell in the project root:

```powershell
PowerShell -ExecutionPolicy Bypass -File .\run_project.ps1 etl
PowerShell -ExecutionPolicy Bypass -File .\run_project.ps1 report
```

From Ubuntu WSL2 in the project root:

```bash
bash scripts/setup_hadoop_wsl.sh
bash scripts/run_hdfs_wsl.sh integrate
bash scripts/run_hdfs_wsl.sh integrate-yarn
bash scripts/run_hdfs_wsl.sh stop
```

The report can also be rebuilt from existing curated outputs with `.venv\Scripts\python.exe code\dashboard\build_report.py`.

## Sources and limitations

- NSE EOD market data and raw turnover field: [TejHQ Indian Markets dataset](https://huggingface.co/datasets/tejhq/indian-markets). Its documentation describes prices and turnover in INR and volume in shares; the data is derived from exchange-published files.
- Official reference-list source: [NSE reports](https://www.nseindia.com/all-reports).
- Hadoop release and single-node setup: [Apache Hadoop releases](https://hadoop.apache.org/releases) and [Hadoop 3.5.0 single-node setup](https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/SingleCluster.html).
- Quarterly results are the supplied Fliar BI sample; coverage is incomplete and uneven.
- The current NSE list is a snapshot, not a historical security master. Historical symbol changes are not fully mapped.
- Exact company-name matches remain candidates until a person reviews them. Financial data is not joined to price data.
- The local Spark pipeline and single-node HDFS/YARN setup do not demonstrate multi-machine scale, high availability, production security or comparative performance.
- Unadjusted closing prices do not account for all corporate actions. Volume and turnover are activity proxies, not a full measure of liquidity.
- Check NSE data terms before redistribution or commercial use.
