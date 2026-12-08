#!/usr/bin/env bash
# Genuine HDFS operations for Phase 2 (Tasks 3 & 4).
# Executes against real Apache Hadoop HDFS at hdfs://localhost:9000.

set -euo pipefail

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
export PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"

WIN_PROJECT_DIR="/mnt/c/Users/prasa/Desktop/New folder (3)/airline_sentiment_analysis"
# Hadoop's CLI globber breaks on spaces/parentheses in "New folder (3)",
# so we access the exact same workspace through a clean POSIX symlink.
PROJECT_DIR="${HOME}/airline_sentiment_analysis"
ln -sfn "${WIN_PROJECT_DIR}" "${PROJECT_DIR}"
LOCAL_CSV="${PROJECT_DIR}/data/raw/Tweets.csv"
RETRIEVED_DIR="${PROJECT_DIR}/data/samples"
RETRIEVED_CSV="${RETRIEVED_DIR}/Tweets_retrieved_from_hdfs.csv"

HDFS_BASE="/social_media_sentiment"
HDFS_RAW="${HDFS_BASE}/raw"
HDFS_PROCESSED="${HDFS_BASE}/processed"
HDFS_OUTPUT="${HDFS_BASE}/output"
HDFS_RAW_FILE="${HDFS_RAW}/Tweets.csv"
HDFS_COPY_FILE="${HDFS_PROCESSED}/Tweets_copy.csv"

echo "=== 0. Verify Hadoop daemons and HDFS health ==="
jps
hdfs dfsadmin -report | head -n 25

echo ""
echo "=== 1. Create HDFS directory structure ==="
hdfs dfs -mkdir -p "${HDFS_RAW}" "${HDFS_PROCESSED}" "${HDFS_OUTPUT}"
hdfs dfs -ls /
hdfs dfs -ls "${HDFS_BASE}"

echo ""
echo "=== 2. Upload Tweets.csv to HDFS raw directory ==="
hdfs dfs -put -f "${LOCAL_CSV}" "${HDFS_RAW_FILE}"

echo ""
echo "=== 3. List HDFS files & check file sizes ==="
hdfs dfs -ls -h "${HDFS_RAW}"
hdfs dfs -du -h "${HDFS_RAW_FILE}"
hdfs dfs -stat "%n | size=%b bytes | replication=%r | blocksize=%o" "${HDFS_RAW_FILE}"

echo ""
echo "=== 4. Read a sample of the stored dataset directly from HDFS ==="
hdfs dfs -head "${HDFS_RAW_FILE}"
echo ""

echo ""
echo "=== 5. Copy file inside HDFS (raw -> processed) ==="
hdfs dfs -cp -f "${HDFS_RAW_FILE}" "${HDFS_COPY_FILE}"
hdfs dfs -ls -h "${HDFS_PROCESSED}"

echo ""
echo "=== 6. Download (retrieve) file from HDFS back to local disk ==="
mkdir -p "${RETRIEVED_DIR}"
rm -f "${RETRIEVED_CSV}"
hdfs dfs -get "${HDFS_RAW_FILE}" "${RETRIEVED_CSV}"

echo ""
echo "=== 7. Validate original vs HDFS vs retrieved file sizes & checksums ==="
ORIGINAL_BYTES=$(stat -c %s "${LOCAL_CSV}")
HDFS_BYTES=$(hdfs dfs -stat "%b" "${HDFS_RAW_FILE}")
RETRIEVED_BYTES=$(stat -c %s "${RETRIEVED_CSV}")
ORIGINAL_SHA=$(sha256sum "${LOCAL_CSV}" | awk '{print $1}')
RETRIEVED_SHA=$(sha256sum "${RETRIEVED_CSV}" | awk '{print $1}')

echo "Original local bytes  : ${ORIGINAL_BYTES}"
echo "HDFS stored bytes     : ${HDFS_BYTES}"
echo "Retrieved local bytes : ${RETRIEVED_BYTES}"
echo "Original SHA-256      : ${ORIGINAL_SHA}"
echo "Retrieved SHA-256     : ${RETRIEVED_SHA}"

if [[ "${ORIGINAL_BYTES}" != "${HDFS_BYTES}" || "${ORIGINAL_BYTES}" != "${RETRIEVED_BYTES}" || "${ORIGINAL_SHA}" != "${RETRIEVED_SHA}" ]]; then
    echo "ERROR: Validation mismatch detected!" >&2
    exit 1
fi

echo "SUCCESS: All HDFS operations and integrity validations passed!"
