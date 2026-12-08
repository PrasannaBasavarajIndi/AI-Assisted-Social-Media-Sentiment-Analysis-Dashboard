#!/usr/bin/env bash
# Phase 6 Task 1: Complete End-to-End Project Verification Script.
# Tests all 8 workflow steps against genuine Hadoop HDFS, PySpark, and Streamlit.

set -euo pipefail

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/opt/hadoop/etc/hadoop}"
export SPARK_LOCAL_IP="127.0.0.1"
export PYSPARK_PYTHON="${HOME}/venv_airline/bin/python"
export PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${SPARK_HOME}/bin"

WIN_PROJECT_DIR="/mnt/c/Users/prasa/Desktop/New folder (3)/airline_sentiment_analysis"
PROJECT_DIR="${HOME}/airline_sentiment_analysis"
ln -sfn "${WIN_PROJECT_DIR}" "${PROJECT_DIR}"
cd "${PROJECT_DIR}"

echo "=== [1/8] Starting Hadoop HDFS services ==="
bash hadoop/scripts/start_hdfs.sh
hdfs dfsadmin -safemode wait

echo ""
echo "=== [2/8] Running HDFS operations & upload/retrieval checksum checks ==="
bash hadoop/scripts/hdfs_operations.sh

echo ""
echo "=== [3-6/8] Running PySpark HDFS read, cleaning, 5+ analytics & HDFS/local saves ==="
"${HOME}/venv_airline/bin/python" scripts/run_phase3_pipeline.py

echo ""
echo "=== [7-8/8] Running full pytest suite (unit + live HDFS integration + Streamlit AppTest) ==="
"${HOME}/venv_airline/bin/pytest" tests/ -v

echo ""
echo "=== [8b/8] Probing live Streamlit server on port 8501 ==="
"${HOME}/venv_airline/bin/streamlit" run dashboard/app.py --server.headless true --server.port 8501 >/tmp/st_e2e.log 2>&1 &
ST_PID=$!
sleep 4
HTTP_CODE=$(curl -s -o /tmp/st_health.txt -w "%{http_code}" http://127.0.0.1:8501/_stcore/health || echo "000")
HEALTH_BODY=$(cat /tmp/st_health.txt 2>/dev/null || true)
kill "${ST_PID}" 2>/dev/null || true
wait "${ST_PID}" 2>/dev/null || true

echo "Streamlit health: body=${HEALTH_BODY} HTTP=${HTTP_CODE}"
if [[ "${HTTP_CODE}" != "200" || "${HEALTH_BODY}" != "ok" ]]; then
    echo "ERROR: Streamlit health check failed!" >&2
    cat /tmp/st_e2e.log >&2 || true
    exit 1
fi

echo ""
echo "=== Stopping Hadoop HDFS services cleanly ==="
bash hadoop/scripts/stop_hdfs.sh

echo ""
echo "ALL 8 END-TO-END PROJECT WORKFLOW CHECKS PASSED!"
