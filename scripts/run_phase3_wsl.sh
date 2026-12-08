#!/usr/bin/env bash
# End-to-end Phase 3 WSL2 execution script:
# 1. Runs unit tests
# 2. Starts Hadoop HDFS daemons
# 3. Executes PySpark Phase 3 pipeline reading/writing real HDFS
# 4. Verifies HDFS processed/output directories and stops HDFS cleanly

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

echo "=== Step 1: Running Phase 3 Unit Tests ==="
"${HOME}/venv_airline/bin/pytest" tests/unit -v

echo ""
echo "=== Step 2: Starting Hadoop HDFS Daemons ==="
bash hadoop/scripts/start_hdfs.sh
hdfs dfsadmin -safemode wait

echo ""
echo "=== Step 3: Running PySpark Phase 3 Pipeline Against Live HDFS ==="
mkdir -p logs
"${HOME}/venv_airline/bin/python" scripts/run_phase3_pipeline.py 2>&1 | tee logs/phase3_pyspark_pipeline.log

echo ""
echo "=== Step 4: Verifying HDFS Processed & Output Directories ==="
hdfs dfs -ls -h /social_media_sentiment/processed
hdfs dfs -ls -h /social_media_sentiment/output

echo ""
echo "=== Step 5: Stopping Hadoop HDFS Daemons ==="
bash hadoop/scripts/stop_hdfs.sh
