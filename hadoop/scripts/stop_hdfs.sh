#!/usr/bin/env bash
# Gracefully stop Hadoop HDFS daemons.

set -euo pipefail

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
export PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"

echo "Stopping Hadoop HDFS daemons..."
"${HADOOP_HOME}/sbin/stop-dfs.sh"

echo "Remaining JVM processes (jps):"
jps
