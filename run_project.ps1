param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet("etl", "ml", "report")]
    [string]$Task
)

$ErrorActionPreference = "Stop"
$projectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -LiteralPath $projectRoot
$python = Join-Path $projectRoot ".venv\Scripts\python.exe"
$report = Join-Path $projectRoot "dataset\processed\dashboard_report.html"

if ($Task -eq "report") {
    if (-not (Test-Path -LiteralPath $report)) {
        throw "Static report not found. Run ETL or ML once to create it."
    }
    Start-Process -FilePath $report
    exit 0
}

if (-not (Test-Path -LiteralPath $python)) {
    throw "Python environment not found. Set it up and install requirements.txt first."
}

$shortPython = (cmd /c 'for %I in (".venv\Scripts\python.exe") do @echo %~sI').Trim()
$shortProject = Split-Path -Parent (Split-Path -Parent (Split-Path -Parent $shortPython))
$bundledHadoop = Join-Path $projectRoot ".hadoop-native\hadoop-3.5.0"
if (-not (Test-Path (Join-Path $bundledHadoop "bin\winutils.exe"))) {
    throw "Bundled Hadoop Windows utilities are missing: $bundledHadoop"
}
$env:TEMP = Join-Path $shortProject ".spark-tmp"
$env:TMP = $env:TEMP
$env:TMPDIR = $env:TEMP
$env:SPARK_HOME = Join-Path $shortProject ".venv\Lib\site-packages\pyspark"
$env:PYSPARK_PYTHON = $shortPython
$env:PYSPARK_DRIVER_PYTHON = $shortPython
$env:HADOOP_HOME = Join-Path $shortProject ".hadoop-native\hadoop-3.5.0"
$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"
New-Item -ItemType Directory -Force -Path $env:TEMP | Out-Null

if ($Task -eq "ml") {
    & $python code/ml/ml_pipeline.py
} else {
    & $python code/processing/nse_spark_analysis.py
}
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

if ($Task -eq "etl") {
    & $python code/processing/inspect_execution_plan.py
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
}

# This reads saved Parquet/JSON/CSV outputs only; it does not start Spark or ML.
& $python code/dashboard/build_report.py
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}
