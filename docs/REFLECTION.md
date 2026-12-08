# Project Reflection
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

---

## 1. What We Learned

1. **Genuine Big Data Storage vs. Local Files**:
   Setting up and operating real pseudo-distributed **Apache Hadoop 3.3.6 HDFS** taught us how `NameNode` (metadata/namespace), `DataNode` (block storage), and `SecondaryNameNode` (checkpointing) work together, and how `hdfs dfs` commands (`mkdir`, `put`, `ls`, `du`, `stat`, `head`, `cp`, `get`) manage distributed datasets reliably with SHA-256 verification.
2. **Distributed Processing with PySpark**:
   Using **Apache Spark 3.5.3** (`PySpark`) showed why schema enforcement (`StructType`), multiline CSV parsing (`multiLine=True`, `escape='"'`), native JVM SQL functions (`regexp_replace`, `to_timestamp`), and columnar **Parquet** persistence matter far more at scale than naive single-machine pandas scripts.
3. **Interactive Visual Storytelling**:
   Connecting **Plotly** and **Streamlit** directly to Spark-computed summary outputs (`airline_daily_sentiment.csv`, `word_frequency_detailed.parquet`, `negative_reasons_by_airline.csv`) demonstrated how an end-to-end Big Data pipeline becomes actionable for business stakeholders.

---

## 2. Technical Challenges Faced & How We Solved Them

- **Windows Host Incompatibility (`JDK 23` & `Python 3.13` & Native HDFS)**:
  The Windows host had Java 23.0.1 (unsupported by Hadoop 3.3.x due to `Subject.getSubject()` removal) and Python 3.13.5 (newer than PySpark 3.5.x's 3.8–3.12 range), while native Windows HDFS relies on brittle `winutils.exe` binaries. Moving the Hadoop + Spark runtime into **WSL2 Ubuntu 24.04 LTS** with **OpenJDK 11** and **Python 3.12** solved all three cleanly.
- **Hadoop CLI Failure on Spaces/Parentheses in Path (`New folder (3)`)**:
  `hdfs dfs -put` threw `No such file or directory` on `/mnt/c/.../New folder (3)/...`. Creating a POSIX symlink (`~/airline_sentiment_analysis`) pointing to the workspace eliminated the issue without duplicating files.
- **Python 3.12 `distutils` Removal with PySpark 3.5.3**:
  Importing `pyspark.ml.feature` failed with `ModuleNotFoundError: No module named 'distutils'`. Installing `setuptools>=69.0.0` in the virtual environment restored compatibility cleanly.
- **Multiline Tweets & Duplicate `tweet_id`s**:
  Inspecting `Tweets.csv` revealed embedded line breaks inside quoted tweet text, `36` exact duplicate rows, and `119` additional duplicate `tweet_id` rows (`14,640 -> 14,485` unique tweets), requiring `multiLine=True` and deterministic `Window` deduplication.
- **WSL2 Ephemeral `/tmp` & IPv6 Download Stalls**:
  Single-stream downloads over WSL2 IPv6 stalled and `/tmp` cleared on WSL idle restarts; using IPv4 multi-stream `aria2c` into `/var/tmp` and immediate extraction resolved both.

---

## 3. Role of AI & How AI Improved the Solution

- **AI Tool Used**: **Google Antigravity** (plus reserved log slot in `AI_Assistance_Documentation.md` for team ChatGPT prompts).
- **Where AI Helped Most**:
  1. **Environment & Compatibility Diagnosis**: Identified the exact JDK 23 / Python 3.13 / Windows HDFS issues up front before wasting hours debugging broken Windows installations.
  2. **Modular Code Scaffolding & Testing**: Structured `src/utils/`, `src/ingestion/`, `src/preprocessing/`, `src/analytics/`, `src/visualization/`, and `dashboard/app.py` with clean `pytest` + Streamlit `AppTest` verification.
  3. **Measured Performance Optimization**: Eliminated 5 redundant uncached CSV scans in `tweet_cleaner.py` and self-joins/double-scans in `sentiment_analyzer.py`, reducing measured total HDFS+Spark pipeline runtime from **`36.281s` to `28.493s` (`21.5%` faster)** while preserving **100% identical SHA-256 analytical outputs** and fixing all 16 Spark `WindowExec` warnings.
- **Human Verification Discipline**: Every AI-suggested optimization and script was tested independently against live HDFS, pandas cross-checks, and `pytest`, ensuring zero hallucinated metrics or unverified claims.

---

## 4. Key Insights Obtained From the Dataset

- **Strongly Negative Skew**: Across `14,485` unique tweets (`2015-02-17` to `2015-02-24`), **`62.71%`** (`9,084`) are Negative, **`21.18%`** (`3,068`) are Neutral, and only **`16.11%`** (`2,333`) are Positive.
- **Airline Performance Gap**: Legacy carriers **US Airways (`77.69%` negative)**, **American (`71.66%` negative)**, and **United (`68.89%` negative)** drew the harshest criticism, whereas **Virgin America (`30.16%` positive, `35.91%` negative)** and **Delta (`24.48%` positive)** performed significantly better.
- **Primary Complaint Drivers**: **Customer Service Issue** (`2,882` tweets, `31.73%`) and **Late Flight** (`1,653` tweets, `18.20%`) together cause nearly half of all negative airline tweets, followed by **Cancelled Flight** (`832`, `9.16%`) and **Lost Luggage** (`718`, `7.90%`).
- **Temporal Spike**: Tweet volume surged on **`2015-02-22`** (`2,388` tweets, **`72.91%`** negative) and peaked on **`2015-02-23`** (`3,511` tweets, `66.70%` negative), showing how operational disruptions drive sudden sentiment spikes.
