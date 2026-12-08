#!/usr/bin/env bash
# Configure Python virtual environment, Spark 3.5.3 environment variables,
# and Hadoop/Spark integration inside WSL2 Ubuntu.

set -euo pipefail

VENV_DIR="${HOME}/venv_airline"
SPARK_CONF_DIR="/opt/spark/conf"

echo "=== 1. Creating Python virtual environment at ${VENV_DIR} ==="
python3 -m venv "${VENV_DIR}"
"${VENV_DIR}/bin/pip" install --upgrade pip -q
"${VENV_DIR}/bin/pip" install \
    pyspark==3.5.3 \
    "setuptools>=69.0.0" \
    "pyarrow>=14.0.0,<20.0.0" \
    "pandas>=2.1.0,<2.4.0" \
    "numpy>=1.26.0,<2.4.0" \
    pyyaml \
    pytest \
    plotly \
    streamlit \
    nltk \
    vaderSentiment \
    scikit-learn \
    tqdm

echo "=== 2. Configuring ${SPARK_CONF_DIR}/spark-env.sh ==="
cat <<EOF > "${SPARK_CONF_DIR}/spark-env.sh"
export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON=${VENV_DIR}/bin/python
EOF
chmod +x "${SPARK_CONF_DIR}/spark-env.sh"

echo "=== 3. Updating ~/.bashrc with Spark & PySpark variables ==="
if ! grep -q "SPARK_HOME=/opt/spark" "${HOME}/.bashrc"; then
    cat <<'EOF' >> "${HOME}/.bashrc"

# Apache Spark 3.5.3 & PySpark Configuration
export SPARK_HOME=/opt/spark
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON=/home/prasanna/venv_airline/bin/python
export PATH=$PATH:$SPARK_HOME/bin
EOF
fi

echo "=== 4. Verifying PySpark import ==="
"${VENV_DIR}/bin/python" -c "import pyspark, pyarrow, pandas, yaml, pytest; print('PYSPARK_ENV_OK', pyspark.__version__)"
