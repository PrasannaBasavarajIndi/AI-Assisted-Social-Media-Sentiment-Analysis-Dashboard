# Software Installation Checklist & Windows Compatibility Audit

This document records the **Phase 1 environment audit** performed on the Windows workstation, identifies real compatibility risks on Windows, recommends the most reliable genuine execution environment, and provides an actionable checklist.

> **Important**: No software was installed and no system settings were changed during Phase 1.

---

## 1. Current Workstation Audit (Observed Findings)

| Component | Status | Observed Version / Location | Notes |
| :--- | :--- | :--- | :--- |
| **Operating System** | Installed | Windows (`C:\Users\prasa\Desktop\New folder (3)`) | Workspace path contains spaces and parentheses (`New folder (3)`). |
| **Python** | Installed | **Python 3.13.5** (`C:\software\python\python.exe`) | Global Python has `pandas 2.3.3`, `plotly 6.5.2`, `nltk 3.9.2`, `scikit-learn 1.7.2`, `torch 2.9.1`, `transformers 4.57.1`, `pytest 9.1.1`. Missing `pyspark`, `vaderSentiment`. |
| **Java (JDK)** | Installed | **Java 23.0.1** (`C:\Program Files\Java\jdk-23\bin\java.exe`) | `JAVA_HOME` environment variable is **unset**. Java 23 is **incompatible** with Hadoop 3.3.x / Spark 3.5.x. |
| **Hadoop / HDFS** | **Not Installed** | `hadoop` not found on `PATH` | `HADOOP_HOME` is **unset**. |
| **Apache Spark** | **Not Installed** | `spark-submit` not found on `PATH` | `SPARK_HOME` and `PYSPARK_PYTHON` are **unset**. `pyspark` not installed. |
| **WSL2** | Binary Present | `C:\Windows\system32\wsl.exe` exists | Restricted sandbox returned `Wsl/E_ACCESSDENIED` when querying `wsl -l -v`. Run `wsl -l -v` in your own PowerShell to confirm if Ubuntu is already installed. |
| **Docker Installer** | Installer File Only | `C:\software\Docker Desktop Installer.exe` | Installer file is present in `C:\software\`; not verified as installed/running. |

---

## 2. Windows Compatibility Issues Identified

Running **genuine Hadoop HDFS + Apache Spark** directly on native Windows introduces several known failure points:

1. **Java 23 Incompatibility with Hadoop & Spark**:
   - Your installed **JDK 23.0.1** removed/restricted `Subject.getSubject()` and SecurityManager APIs that Hadoop's `UserGroupInformation` calls.
   - Running Hadoop 3.3.x/3.4.x or Spark 3.5.x on Java 23 causes `UnsupportedOperationException: getSubject is not supported` during HDFS and Spark startup.
   - **Fix**: Use **OpenJDK 11** (safest for both Hadoop 3.3.6 and Spark 3.5.x) or **OpenJDK 17** (supported by Spark 3.5.x and Hadoop 3.4.0).
2. **Python 3.13 Incompatibility with PySpark 3.5.x**:
   - Your installed **Python 3.13.5** is newer than PySpark 3.5.x's supported range (**Python 3.8 – 3.12**). Worker serialization (`cloudpickle`) and standard library changes in Python 3.13 trigger runtime errors in PySpark 3.5.x workers.
   - **Fix**: Use **Python 3.10 or 3.11** in a project-local virtual environment (`.venv`).
3. **Hadoop HDFS Requires POSIX / Native `winutils.exe` Workarounds on Windows**:
   - Hadoop HDFS is built for Linux (`start-dfs.sh`, POSIX file permissions, UNIX symlinks).
   - Native Windows requires matching third-party `winutils.exe` and `hadoop.dll` binaries, often suffers from `NameNode` format errors, `DataNode` volume locking, and `ExitCodeException` permission failures.
4. **Spaces & Parentheses in Windows Project Path**:
   - The path `C:\Users\prasa\Desktop\New folder (3)` contains spaces and parentheses (`(3)`), which frequently break unquoted `.cmd`/`.bat` scripts in Hadoop and Spark on native Windows.

---

## 3. Recommended Genuine Execution Environment

### Strong Recommendation: **Windows 10/11 + WSL2 (Ubuntu 22.04 LTS)**

Using **WSL2 with Ubuntu 22.04 LTS** gives you a **genuine Linux kernel** inside Windows without dual-booting or altering your global Windows JDK 23 / Python 3.13 installations:
- Runs **real Apache Hadoop 3.3.6 HDFS** (`NameNode`, `DataNode`, `SecondaryNameNode`) using official Apache Linux releases—zero `winutils.exe` hacks.
- Runs **real Apache Spark 3.5.3** natively with `OpenJDK 11` and `Python 3.10/3.11`.
- Google Antigravity / VS Code connects directly to WSL2 or accesses your project files under `/mnt/c/Users/prasa/Desktop/New folder (3)/airline_sentiment_analysis`.
- All 5 team members on Windows 10/11 get an identical, reproducible Linux environment.

*(Alternative: **Docker Desktop** with Linux containers for Hadoop + Spark, though WSL2 is lighter, easier to debug in class/viva, and simpler for 5 beginners to inspect via standard `hdfs dfs` and `spark-submit` commands.)*

---

## 4. Target Software Versions (Compatible Stack)

| Software | Recommended Version | Purpose |
| :--- | :--- | :--- |
| **WSL2 Linux Distro** | Ubuntu 22.04 LTS (or 24.04 LTS) | Genuine POSIX runtime for Hadoop & Spark |
| **Java JDK** | OpenJDK 11 (`openjdk-11-jdk`) | JVM runtime required by Hadoop 3.3.6 & Spark 3.5.3 |
| **Apache Hadoop** | **3.3.6** | Genuine HDFS storage (`hdfs://localhost:9000`) |
| **Apache Spark** | **3.5.3** (`spark-3.5.3-bin-hadoop3`) | Distributed PySpark processing & Spark MLlib |
| **Python** | **3.10.x** or **3.11.x** (`.venv`) | PySpark worker compatibility + NLP + Plotly |
| **Dataset** | Kaggle `Tweets.csv` | Twitter US Airline Sentiment dataset (~14,640 tweets) |

---

## 5. Step-by-Step Installation Checklist (For Approval Before Phase 2)

### Step A: Verify or Enable WSL2 (Run in Windows PowerShell as Administrator)
- [ ] Check existing WSL distributions:
  ```powershell
  wsl -l -v
  ```
- [ ] If Ubuntu is not installed yet, install WSL2 + Ubuntu 22.04:
  ```powershell
  wsl --install -d Ubuntu-22.04
  ```
  *(Restart Windows if prompted, then complete Ubuntu username/password setup.)*

### Step B: Install OpenJDK 11, Python 3.10/3.11, & SSH inside WSL2 Ubuntu
- [ ] Update Ubuntu packages and install prerequisites:
  ```bash
  sudo apt update && sudo apt upgrade -y
  sudo apt install -y openjdk-11-jdk python3 python3-venv python3-pip openssh-server wget tar curl
  ```
- [ ] Verify Java & Python versions inside WSL2:
  ```bash
  java -version      # Should show OpenJDK 11
  python3 --version  # Ubuntu 22.04 ships Python 3.10.x (Ubuntu 24.04 ships 3.12.x)
  ```
- [ ] Enable passwordless SSH to `localhost` (required by Hadoop `start-dfs.sh`):
  ```bash
  sudo service ssh start
  ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa
  cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
  chmod 0600 ~/.ssh/authorized_keys
  ssh localhost "echo SSH_OK"
  ```

### Step C: Install Apache Hadoop 3.3.6 inside WSL2
- [ ] Download and extract Hadoop 3.3.6 to `/opt/hadoop` (or `~/bigdata/hadoop`):
  ```bash
  wget https://downloads.apache.org/hadoop/common/hadoop-3.3.6/hadoop-3.3.6.tar.gz
  tar -xzf hadoop-3.3.6.tar.gz
  sudo mv hadoop-3.3.6 /opt/hadoop
  sudo chown -R $USER:$USER /opt/hadoop
  ```

### Step D: Install Apache Spark 3.5.3 inside WSL2
- [ ] Download and extract Spark 3.5.3 (prebuilt for Hadoop 3) to `/opt/spark`:
  ```bash
  wget https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz
  tar -xzf spark-3.5.3-bin-hadoop3.tgz
  sudo mv spark-3.5.3-bin-hadoop3 /opt/spark
  sudo chown -R $USER:$USER /opt/spark
  ```

### Step E: Configure Environment Variables (`~/.bashrc` inside WSL2)
- [ ] Add Hadoop, Spark, and Java environment variables:
  ```bash
  export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
  export HADOOP_HOME=/opt/hadoop
  export SPARK_HOME=/opt/spark
  export PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin
  ```
- [ ] Reload and verify:
  ```bash
  source ~/.bashrc
  hadoop version
  spark-submit --version
  ```

### Step F: Create Project Virtual Environment & Install `requirements.txt`
- [ ] Navigate to the project folder and create `.venv`:
  ```bash
  cd "/mnt/c/Users/prasa/Desktop/New folder (3)/airline_sentiment_analysis"
  python3 -m venv .venv
  source .venv/bin/activate
  pip install --upgrade pip
  pip install -r requirements.txt
  ```

### Step G: Stage Dataset
- [ ] Download `Tweets.csv` (Twitter US Airline Sentiment from Kaggle) and place it at:
  `airline_sentiment_analysis/data/raw/Tweets.csv`
