#!/usr/bin/env bash
# Start SSH (if stopped in WSL2) and launch Hadoop HDFS daemons.

set -euo pipefail

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-11-openjdk-amd64}"
export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
export PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"

if ! pgrep -x sshd >/dev/null 2>&1; then
    echo "Starting SSH service..."
    sudo service ssh start || true
fi

echo "Starting Hadoop HDFS daemons..."
"${HADOOP_HOME}/sbin/start-dfs.sh"

echo "Running JVM processes (jps):"
jps
