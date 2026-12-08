#!/usr/bin/env bash
# Configure passwordless SSH, environment variables in ~/.bashrc,
# format NameNode (if not already formatted), and start HDFS daemons.

set -euo pipefail

export JAVA_HOME="/usr/lib/jvm/java-11-openjdk-amd64"
export HADOOP_HOME="/opt/hadoop"
export PATH="${PATH}:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin"

mkdir -p "${HOME}/.ssh"
chmod 700 "${HOME}/.ssh"
if [[ ! -f "${HOME}/.ssh/id_rsa" ]]; then
    ssh-keygen -t rsa -P "" -f "${HOME}/.ssh/id_rsa"
fi
touch "${HOME}/.ssh/authorized_keys"
if ! grep -qf "${HOME}/.ssh/id_rsa.pub" "${HOME}/.ssh/authorized_keys"; then
    cat "${HOME}/.ssh/id_rsa.pub" >> "${HOME}/.ssh/authorized_keys"
fi
chmod 600 "${HOME}/.ssh/authorized_keys"
ssh-keyscan -H localhost,127.0.0.1,0.0.0.0 >> "${HOME}/.ssh/known_hosts" 2>/dev/null || true

if ! grep -q "HADOOP_HOME=/opt/hadoop" "${HOME}/.bashrc"; then
    cat <<'EOF' >> "${HOME}/.bashrc"

# Hadoop & Java 11 Configuration
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_HOME=/opt/hadoop
export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin
EOF
fi

echo "=== Verifying passwordless SSH to localhost ==="
ssh -o BatchMode=yes localhost "echo SSH_LOCALHOST_OK"

if [[ ! -f /var/lib/hadoop/dfs/namenode/current/VERSION ]]; then
    echo "=== Formatting HDFS NameNode ==="
    hdfs namenode -format -nonInteractive
else
    echo "=== NameNode already formatted (skipping format) ==="
fi

echo "=== Starting HDFS Daemons ==="
"${HADOOP_HOME}/sbin/start-dfs.sh"
sleep 3

echo "=== Active JVM Daemons (jps) ==="
jps

echo "=== Waiting for SafeMode to leave ==="
hdfs dfsadmin -safemode wait

echo "=== HDFS Cluster Report ==="
hdfs dfsadmin -report | head -n 30
