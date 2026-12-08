# AI Assistance Documentation
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

- **Project Root**: `airline_sentiment_analysis/`
- **Primary AI Assistant Used**: Google Antigravity (plus reserved section below for team ChatGPT prompts/responses)
- **Verification Standard**: Every AI-assisted change in this document is backed by actual file edits, passing `pytest` suites, live Hadoop HDFS + PySpark execution logs, and mathematical SHA-256 output equivalence checks. Zero timings or metrics were fabricated.

---

## 1. AI Code Review Findings (Phase 3 Baseline Audit)

Reviewing the initial Phase 3 PySpark implementation identified six concrete improvement opportunities:

| Area | Issue Observed in Baseline Code | Improvement Applied |
| :--- | :--- | :--- |
| **Data Loading & Error Handling** | `read_tweets_csv()` returned a lazy DataFrame without validating empty URIs, missing HDFS paths, or 0-row files until downstream actions failed. | Added non-empty URI checks, `AnalysisException` -> `FileNotFoundError` guidance, and early `df.head(1)` empty-dataset guard (`src/ingestion/hdfs_reader.py`). |
| **Data Cleaning** | `clean_tweets_pipeline()` called `.count()` five separate times on uncached DataFrames, forcing Spark to re-read `Tweets.csv` from HDFS and re-run `dropDuplicates()` / `Window` shuffles multiple times. | Added targeted `StorageLevel.MEMORY_AND_DISK` caching on `raw_df`, `exact_dedup`, `id_dedup`, and `df_final`, followed by explicit `.unpersist()` cleanup (`src/preprocessing/tweet_cleaner.py`). |
| **Text Preprocessing** | Native `pyspark.sql.functions` (`regexp_replace`, `lower`, `trim`) were already used instead of Python UDFs, preserving JVM Catalyst execution. | Retained native JVM regex functions and combined preprocessing cleanly with cached deduplicated input. |
| **Aggregations** | `compute_airline_sentiment()` and `compute_sentiment_trends_over_time()` scanned `cleaned_df` twice and performed shuffle joins; `compute_sentiment_distribution()` and `compute_negative_reasons()` issued separate `.count()` scans. | Replaced joins with single-pass `Window.partitionBy(...)` over grouped rows and computed totals directly from small cached grouped summaries (`src/analytics/sentiment_analyzer.py`). |
| **Performance (Dual Writes)** | `save_spark_and_local_csv()` wrote Parquet to HDFS and then called `.toPandas()`, recomputing uncached summary DataFrames twice. | Added brief `.cache()` / `.unpersist()` around each small analytical DataFrame during HDFS Parquet + local CSV export (`scripts/run_phase3_pipeline.py`). |
| **Spark Networking** | `SparkSession` occasionally logged `WARN Utils: Set SPARK_LOCAL_IP` when invoked outside `spark-env.sh`. | Added `.config("spark.driver.host", "127.0.0.1")` in `src/utils/spark_session.py`. |

---

## 2. Genuine AI-Assisted Development Examples

### Example 1 — Eliminating Repeated HDFS Re-Scans & Redundant Shuffles in Data Cleaning
1. **Original Problem**:
   In `src/preprocessing/tweet_cleaner.py`, tracking cleaning counts (`raw_count`, `after_exact_count`, `after_id_count`, `after_empty_count`, `final_count`) triggered 5 separate Spark jobs against uncached DataFrames, causing `cleaning_and_cache_sec` to take `14.203s` on `14,640` tweets.
2. **Exact Prompt Used**:
   > "Review `src/preprocessing/tweet_cleaner.py` for repeated computations and missing caching. Optimize `clean_tweets_pipeline` and `remove_duplicates` using appropriate Spark persistence and `unpersist()` cleanup while keeping exact cleaning semantics and stage counts unchanged."
3. **Generated Solution**:
   Persist `raw_df`, `exact_dedup`, and `id_dedup` with `StorageLevel.MEMORY_AND_DISK` during count extraction, persist `df_final` for downstream analytics, and immediately call `.unpersist()` on intermediate DataFrames once no longer needed.
4. **Changes Made to the Code**:
   - File: `src/preprocessing/tweet_cleaner.py`
   - Imported `StorageLevel` from `pyspark`.
   - Updated `remove_duplicates()` to `.persist(StorageLevel.MEMORY_AND_DISK)` `exact_dedup` and `id_dedup` and `.unpersist()` `exact_dedup` after `after_id_count`.
   - Updated `clean_tweets_pipeline()` to `.persist()` `raw_df`, `.unpersist()` `cached_raw` and `df_dedup` after materializing `df_final`.
5. **Actual Error or Performance Issue**:
   Baseline benchmark (`data/processed/phase4_benchmark_baseline.json`) measured `cleaning_and_cache_sec = 14.203s`.
6. **How Final Solution Was Verified**:
   - Unit test `pytest tests/unit/test_phase3_spark.py -v` passed.
   - Live HDFS benchmark (`scripts/benchmark_phase4.py --label optimized --compare`) confirmed identical cleaning counts (`14640 -> 14604 -> 14485 -> 14485 -> 14485`) and identical SHA-256 hashes across all 7 analytical tables.
7. **Improvement Achieved**:
   `cleaning_and_cache_sec` dropped from **`14.203s` to `8.171s`** (**42.5% faster**, saving `6.032s`).

---

### Example 2 — Replacing Self-Joins & Double Scans with Single-Pass Aggregations (and Fixing Spark `WindowExec` Warning)
1. **Original Problem**:
   `compute_airline_sentiment()` and `compute_sentiment_trends_over_time()` in `src/analytics/sentiment_analyzer.py` ran two full `groupBy` aggregations on `cleaned_df` and joined them back on `airline` / `tweet_date`. Meanwhile, `compute_sentiment_distribution()` and `compute_negative_reasons()` triggered extra full scans via `.count()`.
2. **Exact Prompt Used**:
   > "Refactor `src/analytics/sentiment_analyzer.py` to eliminate redundant full-DataFrame scans and shuffle joins using single-pass aggregations and Spark Window functions, without altering any output columns, rounding, or sorting, and without introducing Spark warnings."
3. **Generated Solution**:
   - First iteration used `Window.partitionBy("airline")` for airline percentages, `Window.partitionBy("tweet_date")` for daily trends, and `Window.partitionBy()` for overall/negative-reason totals.
   - During live execution, Spark emitted:
     `WARN WindowExec: No Partition Defined for Window operation! Moving all data to a single partition, this can cause serious performance degradation.`
   - Second iteration replaced the unpartitioned `Window.partitionBy()` in `compute_sentiment_distribution()` and `compute_negative_reasons()` with a `.cache()` on the tiny `3`-row / `10`-row grouped summary and a single `F.sum(...).collect()` on that cached summary.
4. **Changes Made to the Code**:
   - File: `src/analytics/sentiment_analyzer.py`
   - Eliminated both self-joins in `compute_airline_sentiment()` and `compute_sentiment_trends_over_time()` using `Window.partitionBy("airline")` and `Window.partitionBy("tweet_date")`.
   - Eliminated unpartitioned `WindowExec` warnings in `compute_sentiment_distribution()` and `compute_negative_reasons()`.
5. **Actual Error or Performance Issue**:
   Unpartitioned `Window.partitionBy()` caused 16 `WARN WindowExec` lines during the first optimized run (`task-344`).
6. **How Final Solution Was Verified**:
   - Re-ran `scripts/benchmark_phase4.py --label optimized --compare` (`logs/phase4_optimized_run.log`): `0` `WindowExec` warnings, `all_validations_passed: true`, and `HASH_EQUIVALENCE_VERIFIED=True`.
7. **Improvement Achieved**:
   Eliminated 2 shuffle joins and 2 full-dataset `.count()` scans, eliminated all `WindowExec` warnings, and kept analytical outputs 100% bit-for-bit identical.

---

### Example 3 — Fail-Fast HDFS Error Handling & Dual-Write Caching
1. **Original Problem**:
   `read_tweets_csv()` in `src/ingestion/hdfs_reader.py` did not validate empty URIs, missing HDFS paths, or 0-row CSV files cleanly, and `save_spark_and_local_csv()` in `scripts/run_phase3_pipeline.py` recomputed uncached summary DataFrames when writing both HDFS Parquet and local CSV files.
2. **Exact Prompt Used**:
   > "Add defensive input and HDFS error handling to `src/ingestion/hdfs_reader.py` (catching `AnalysisException` with actionable HDFS guidance and checking for empty datasets) plus unit tests in `tests/unit/test_phase3_spark.py`, and cache small summaries during dual Parquet/CSV writes."
3. **Generated Solution**:
   Added URI emptiness check (`ValueError`), `AnalysisException` -> `FileNotFoundError` translation, `df.head(1)` empty-dataset check, and `try/finally` `.cache()`/`.unpersist()` in `save_spark_and_local_csv()`.
4. **Changes Made to the Code**:
   - Files: `src/ingestion/hdfs_reader.py`, `scripts/run_phase3_pipeline.py`, `src/utils/spark_session.py`, `tests/unit/test_phase3_spark.py`
5. **Actual Error or Performance Issue**:
   Without fail-fast guards, missing HDFS files or stopped NameNode daemons surfaced deep inside downstream preprocessing stack traces.
6. **How Final Solution Was Verified**:
   - Added `test_read_tweets_csv_error_handling` covering empty URI, missing path, and empty CSV file (`4 passed` in `29.76s`).
   - Live HDFS run confirmed `hdfs_save_sec` dropped from `9.086s` to `6.794s` and `validation_sec` dropped from `3.143s` to `1.874s`.
7. **Improvement Achieved**:
   Clear, beginner-friendly error messages for HDFS failures, `hdfs_save_sec` improved by **25.2%**, and `validation_sec` improved by **40.4%**.

---

### Example 4 — Debugging PySpark 3.5.3 Compatibility on Python 3.12 (`distutils` Removal)
1. **Original Problem**:
   Running `pytest` inside WSL2 Ubuntu 24.04 (`Python 3.12.3`) crashed during test collection.
2. **Exact Prompt / Action Used**:
   > Diagnosed `ModuleNotFoundError: No module named 'distutils'` raised when importing `pyspark.ml.feature` (`RegexTokenizer`, `StopWordsRemover`).
3. **Generated Solution**:
   Python 3.12 removed `distutils` from the standard library, while `pyspark==3.5.3` (`pyspark/ml/image.py`) imports `distutils.version.LooseVersion`. Installing `setuptools>=69.0.0` restores the `distutils` shim cleanly.
4. **Changes Made to the Code**:
   - Updated `requirements.txt` and `scripts/setup_spark_wsl.sh` to require `setuptools>=69.0.0`.
5. **Actual Error**:
   ```text
   /home/prasanna/venv_airline/lib/python3.12/site-packages/pyspark/ml/image.py:31: in <module>
       from distutils.version import LooseVersion
   E   ModuleNotFoundError: No module named 'distutils'
   ```
6. **How Final Solution Was Verified**:
   Re-ran `pytest tests/unit -v` inside `~/venv_airline` -> all `4` tests passed.
7. **Improvement Achieved**:
   Restored full `pyspark.ml` support on Ubuntu 24.04's Python 3.12.3 without downgrading the OS Python interpreter.

---

## 3. Independent Verification: Baseline vs. Optimized Benchmark

Both runs executed end-to-end against **real Hadoop 3.3.6 HDFS** (`hdfs://localhost:9000/social_media_sentiment/raw/Tweets.csv`, `14,640` rows) using `scripts/benchmark_phase4.py`.

### Measured Execution Timings (`time.perf_counter()`)

| Pipeline Stage | Baseline (`phase4_benchmark_baseline.json`) | Optimized (`phase4_benchmark_optimized.json`) | Observed Change |
| :--- | :---: | :---: | :--- |
| **Read Setup (`read_tweets_csv`)** | `3.589s` | `5.505s` | `+1.916s` *(added fail-fast `df.head(1)` HDFS validation)* |
| **Cleaning & Caching** | `14.203s` | `8.171s` | **`-6.032s` (42.5% faster)** |
| **5 Analytical Operations** | `6.259s` | `6.148s` | **`-0.111s` (1.8% faster)** |
| **HDFS Parquet Save** | `9.086s` | `6.794s` | **`-2.292s` (25.2% faster)** |
| **Task 6 Validation** | `3.143s` | `1.874s` | **`-1.269s` (40.4% faster)** |
| **TOTAL END-TO-END** | **`36.281s`** | **`28.493s`** | **`-7.788s` (21.5% faster overall)** |

### Canonical SHA-256 Output Equivalence Verification

`scripts/benchmark_phase4.py --label optimized --compare` verified **`HASH_EQUIVALENCE_VERIFIED=True`** across all 7 analytical outputs:

| Analytical Output Table | Baseline & Optimized SHA-256 Hash (Identical) | Match |
| :--- | :--- | :---: |
| `sentiment_summary` | `40224df3c5e4065124d8acbe3e04a9fb0146222589f26f3a90cc656efed9bf80` | Exact Match |
| `airline_sentiment` | `7f81c001cdcfc5e61eae6f680f0ae7b0ca2cda6be975296ec7094e81ca5f5429` | Exact Match |
| `word_frequency_by_sentiment` | `e328005790900ef5d59b0ab300e14980b211a2fea3215f3027846c7b887cfca9` | Exact Match |
| `word_frequency_overall` | `5deb4ad9bee9d28890895f7cab55ad79edfe0de3499c6c91e5a0c1c3684c4dbd` | Exact Match |
| `negative_reasons` | `38df5944d45540aef8f0cb718c3dbe90edf3909fae38fb52e5c1022b9e45058a` | Exact Match |
| `negative_reasons_by_airline` | `08a879c941ef7ca0330fdea177a883cc518ba987f10b59e5be076cb73bd1074f` | Exact Match |
| `sentiment_trends` | `0d3dc7e746af33bbc8da6935c6b4cf0206fdef7e7e551d1753078c7f07bf60d0` | Exact Match |

---

## 4. Team ChatGPT Prompts & Responses Log (Preserved for Final Submission)

*(Reserved section: paste any ChatGPT prompts, generated PySpark code snippets, and verification notes from your team below so all external AI assistance is preserved verbatim without fabrication.)*

### ChatGPT Entry 01 — *(Pending User Input)*
- **Original Problem**:
- **Exact ChatGPT Prompt**:
- **ChatGPT Response / Generated Solution**:
- **Changes Applied & Verification**:
