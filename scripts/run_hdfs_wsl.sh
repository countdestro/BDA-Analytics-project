#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HADOOP_HOME="${HADOOP_HOME:-${HOME}/opt/hadoop-3.5.0}"
JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
export HADOOP_HOME JAVA_HOME
export HADOOP_CONF_DIR="${ROOT}/config/hadoop"
export HADOOP_LOG_DIR="${HOME}/.cache/bda-hadoop/logs"
export PATH="${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${PATH}"
mkdir -p "$HADOOP_LOG_DIR" "${HOME}/.cache/bda-hadoop/tmp" "${HOME}/.local/share/bda-hadoop"

if [[ ! -x "${HADOOP_HOME}/bin/hdfs" ]]; then
  echo "Hadoop is not installed at ${HADOOP_HOME}. Run scripts/setup_hadoop_wsl.sh first."
  exit 1
fi

start_hdfs() {
  local name_dir="${HOME}/.local/share/bda-hadoop/name/current/VERSION"
  if [[ ! -f "$name_dir" ]]; then
    hdfs namenode -format BDA --nonInteractive
  fi
  if ! hdfs dfsadmin -report >/dev/null 2>&1; then
    hdfs --daemon start namenode
    hdfs --daemon start datanode
    local attempt
    for attempt in $(seq 1 40); do
      if hdfs dfsadmin -report >/dev/null 2>&1; then break; fi
      sleep 1
    done
  fi
  local attempt
  for attempt in $(seq 1 40); do
    if hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'Safe mode is OFF'; then break; fi
    sleep 1
  done
  hdfs dfs -mkdir -p /bda/raw/nse /bda/processed
  hdfs dfsadmin -report
  echo "NameNode UI: http://localhost:9870/"
}

start_yarn() {
  yarn --daemon start resourcemanager
  yarn --daemon start nodemanager
  local attempt
  for attempt in $(seq 1 20); do
    if timeout 8s yarn node -list 2>/dev/null | grep -q 'RUNNING'; then break; fi
    sleep 1
  done
  yarn node -list
  echo "ResourceManager UI: http://localhost:8088/"
}

case "${1:-status}" in
  start) start_hdfs ;;
  status) hdfs dfsadmin -report ;;
  stop)
    yarn --daemon stop nodemanager >/dev/null 2>&1 || true
    yarn --daemon stop resourcemanager >/dev/null 2>&1 || true
    hdfs --daemon stop datanode >/dev/null 2>&1 || true
    hdfs --daemon stop namenode >/dev/null 2>&1 || true
    echo "Stopped local Hadoop daemons. HDFS data remains under ${HOME}/.local/share/bda-hadoop."
    ;;
  start-yarn)
    start_hdfs
    start_yarn
    ;;
  stop-yarn)
    yarn --daemon stop nodemanager
    yarn --daemon stop resourcemanager
    ;;
  yarn-status)
    yarn application -list
    yarn node -list
    ;;
  integrate-yarn)
    start_hdfs
    start_yarn
    SPARK_MASTER=yarn bash "$0" integrate
    ;;
  integrate)
    start_hdfs
    SAMPLE="$(find "${ROOT}/dataset/raw/nse" -path '*/year=2026/*.parquet' -type f -print -quit)"
    if [[ -z "$SAMPLE" ]]; then
      SAMPLE="$(find "${ROOT}/dataset/raw/nse" -name '*.parquet' -type f -print | sort | tail -n 1)"
    fi
    if [[ -z "$SAMPLE" ]]; then echo "No raw NSE Parquet file was found." >&2; exit 1; fi
    PARTITION="$(basename "$(dirname "$SAMPLE")")"
    HDFS_INPUT="/bda/raw/nse/${PARTITION}/$(basename "$SAMPLE")"
    LOCAL_COPY="${HOME}/.cache/bda-hadoop/$(basename "$SAMPLE")"
    cp "$SAMPLE" "$LOCAL_COPY"
    hdfs dfs -mkdir -p "/bda/raw/nse/${PARTITION}"
    hdfs dfs -put -f "$LOCAL_COPY" "$HDFS_INPUT"
    export HDFS_SAMPLE_PATH="hdfs://${HDFS_INPUT}"
    export HDFS_OUTPUT_PATH="hdfs:///bda/processed/${PARTITION}_series_summary"
    PYTHON="${HOME}/.venvs/bda/bin/python"
    if [[ ! -x "$PYTHON" ]]; then echo "Run scripts/setup_hadoop_wsl.sh to create the PySpark environment." >&2; exit 1; fi
    "$PYTHON" "${ROOT}/code/processing/hdfs_integration.py"
    hdfs dfs -ls -R /bda/processed
    hdfs fsck /bda/raw/nse -files -blocks -locations
    ;;
  *) echo "Usage: $0 {start|status|stop|start-yarn|stop-yarn|yarn-status|integrate|integrate-yarn}" >&2; exit 2 ;;
esac
