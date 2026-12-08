# AI Assistance Log (Google Antigravity)
## AI-Assisted Code Generation, Debugging, Optimization & Verification

This log documents genuine AI-assisted engineering interactions across the project lifecycle for **Criterion 3 (AI Assistance — 5 Marks)**. Every entry records the actual task, prompt/intent, errors encountered, applied solution, and real verification output.

---

## Phase 2 Entries

### Entry P2-01 — Dataset Inspection Utility (`Code Generation` + `Verification`)
- **Date**: 2026-12-08
- **Phase / Task**: Phase 2 — Task 1 (Dataset Inspection)
- **Files Created**:
  - `src/ingestion/inspect_dataset.py`
  - `tests/unit/test_inspect_dataset.py`
- **AI Contribution**: Generated a read-only pandas dataset inspector reporting file size, shape, dtypes, sentiment label distribution, `text` length stats, missing counts/percentages, and duplicate row/`tweet_id` checks without modifying `data/raw/Tweets.csv`.
- **Verification**:
  - `pytest tests/unit/test_inspect_dataset.py -v` -> **2 passed** (`test_inspect_dataset_reports_counts_and_does_not_modify_file`, `test_inspect_dataset_raises_on_missing_file`).
  - `python src/ingestion/inspect_dataset.py` -> Verified `3,421,431` bytes, `14,640 rows x 15 columns`, `9,178` negative / `3,099` neutral / `2,363` positive tweets, `36` exact duplicate rows, `155` duplicate `tweet_id`s.

### Entry P2-02 — WSL2 Hadoop Download Stall & `/tmp` Ephemeral Wipe (`Debugging` + `Optimization`)
- **Phase / Task**: Phase 2 — Task 2 (Hadoop 3.3.6 Installation in WSL2 Ubuntu 24.04)
- **Errors Encountered**:
  1. Single-stream `wget` / `curl` inside WSL2 over default IPv6 stalled (`2.7 KB/s` on `dlcdn.apache.org` / `downloads.apache.org`).
  2. Saving the 696 MB tarball to `/tmp` failed on the next WSL command because WSL2 restarted on idle and cleared `/tmp`.
- **AI Diagnosis & Fix**:
  - Forced IPv4 (`-4`) and used multi-stream `aria2c -x 8 -s 8 -k 2M` across all three official Apache mirrors (`dlcdn`, `downloads`, `archive`), saving to `/var/tmp` and extracting immediately to `/opt/hadoop` in the same session.
- **Verification**:
  - Downloaded `696 MiB` at `6.5 MiB/s` average speed; `/opt/hadoop/bin/hadoop version` returned `Hadoop 3.3.6` with `OpenJDK 11.0.33.1`.

### Entry P2-03 — Hadoop CLI Path Failure on Spaces/Parentheses (`Debugging`)
- **Phase / Task**: Phase 2 — Task 3 (HDFS Upload)
- **Error Encountered**:
  ```text
  put: `/mnt/c/Users/prasa/Desktop/New folder (3)/airline_sentiment_analysis/data/raw/Tweets.csv': No such file or directory
  ```
- **AI Diagnosis & Fix**:
  - Hadoop's CLI path/glob parser fails on local paths containing spaces and parentheses (`New folder (3)`).
  - Updated `hadoop/scripts/hdfs_operations.sh` to create and use a clean POSIX symlink (`~/airline_sentiment_analysis -> /mnt/c/Users/prasa/Desktop/New folder (3)/airline_sentiment_analysis`) pointing to the exact workspace directory without duplicating files.
- **Verification**:
  - `hdfs dfs -put` succeeded cleanly; HDFS reported exact size `3421431 bytes`.

### Entry P2-04 — `hdfs dfs -cat | head` SIGPIPE Failure Under `pipefail` (`Debugging` + `Optimization`)
- **Phase / Task**: Phase 2 — Task 3 (Reading Sample from HDFS)
- **Error Encountered**:
  ```text
  cat: Unable to write to output stream.
  ```
  Command exited with code `1` because `head -n 6` closed the pipe early, causing `hdfs dfs -cat` to fail under `set -euo pipefail`.
- **AI Diagnosis & Fix**:
  - Replaced `hdfs dfs -cat ... | head -n 6` in `hadoop/scripts/hdfs_operations.sh` with Hadoop 3's built-in `hdfs dfs -head`, which reads only the initial 1 KB cleanly with exit code `0`.
- **Verification**:
  - Full `hadoop/scripts/hdfs_operations.sh` execution logged in `logs/phase2_hdfs_operations.log` exited with code `0`; SHA-256 checksums matched identically (`ea94b23f41892b290dec3330bb8cf9cb6b8bc669eaae5f3a84c40f7b0de8f15e`).


---

## Phase 3 Entries

### Entry P3-01 — Modular PySpark HDFS Reader, Cleaning & Analytics Pipeline (`Code Generation`)
- **Date**: 2026-12-08
- **Phase / Task**: Phase 3 — Tasks 1–6 (Spark Config, HDFS Ingestion, Data Cleaning, 5 Analytical Operations, Validation)
- **Files Created**:
  - `config/config.yaml`, `config/config.example.yaml`
  - `src/utils/config_loader.py`, `src/utils/spark_session.py`
  - `src/ingestion/hdfs_reader.py`
  - `src/preprocessing/tweet_cleaner.py`
  - `src/analytics/sentiment_analyzer.py`, `src/analytics/validator.py`
  - `scripts/setup_spark_wsl.sh`, `scripts/run_phase3_pipeline.py`, `scripts/run_phase3_wsl.sh`
  - `tests/unit/test_phase3_spark.py`
- **AI Contribution**: Designed modular PySpark pipeline reading `Tweets.csv` directly from `hdfs://localhost:9000/social_media_sentiment/raw/Tweets.csv` with explicit `StructType` + `multiLine=True`, deterministic `Window` deduplication, regex text normalization (preserving `original_text`), Spark MLlib tokenization/stopword removal, 5 ground-truth analytical aggregations, Parquet export back to HDFS, and independent pandas sample cross-validation.

### Entry P3-02 — PySpark 3.5.3 on Python 3.12 `No module named 'distutils'` (`Debugging`)
- **Phase / Task**: Phase 3 — Unit Testing (`tests/unit/test_phase3_spark.py`)
- **Error Encountered**:
  ```text
  pyspark/ml/image.py:31: in <module>
      from distutils.version import LooseVersion
  E   ModuleNotFoundError: No module named 'distutils'
  ```
- **AI Diagnosis & Fix**:
  - Python 3.12 removed `distutils` from the standard library, which `pyspark==3.5.3`'s `pyspark.ml` module still imports.
  - Added `setuptools>=69.0.0` (which provides the `distutils` compatibility shim on Python 3.12) to `requirements.txt` and `scripts/setup_spark_wsl.sh`, and installed it in `~/venv_airline`.
- **Verification**:
  - `pytest tests/unit -v` passed all **3** tests (`test_inspect_dataset.py` x2 + `test_phase3_spark.py` x1) in `19.88s`.

### Entry P3-03 — Native Spark SQL + Columnar Parquet + Explicit Schema (`Optimization`)
- **Phase / Task**: Phase 3 — Tasks 1, 2 & 5
- **Optimizations Applied**:
  - Used explicit `StructType` (`get_tweets_schema()`) instead of `inferSchema=True` (avoids an extra full-dataset HDFS scan).
  - Implemented all text normalization (`regexp_replace`, `lower`, `trim`) and timestamp parsing (`to_timestamp`) using native JVM-backed `pyspark.sql.functions` rather than slow row-by-row Python UDFs.
  - Cached `cleaned_df` before running 7 analytical/save actions and stored outputs in columnar **Parquet** format on HDFS (`/social_media_sentiment/processed/` & `/social_media_sentiment/output/`).
- **Verification**:
  - Full pipeline completed cleanly against live HDFS (`logs/phase3_pyspark_pipeline.log`, exit code `0`): `14,640` raw rows -> `14,485` cleaned unique tweets, `0` nulls in required columns, percentage sums `100.0%` (overall) / `100.01%` (negative reasons), and exact match with independent pandas validation on `Virgin America` (`504` tweets).
