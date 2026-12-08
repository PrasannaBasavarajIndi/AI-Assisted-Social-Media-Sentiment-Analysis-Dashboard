# AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

---

## 1. Title Page

- **Project Title**: AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark
- **Course / Subject**: Big Data Analytics / Distributed Computing Mini-Project
- **Academic Year**: `[2026–2027]`
- **Institution / Department**: `[Department of Computer Science & Engineering / College Name]`
- **Faculty Guide**: `[Professor / Guide Name]`
- **Team Members (5 Members)**:
  1. `[Member 1 Name — Roll No.]` — Big Data Infrastructure & Hadoop HDFS Lead
  2. `[Member 2 Name — Roll No.]` — PySpark ETL & Preprocessing Lead
  3. `[Member 3 Name — Roll No.]` — AI Assistance & Spark Optimization Lead
  4. `[Member 4 Name — Roll No.]` — Spark Analytics & Validation Lead
  5. `[Member 5 Name — Roll No.]` — Interactive Dashboard, Testing & Documentation Lead
- **Platform & Tools**: Windows 10/11 + WSL2 (Ubuntu 24.04.4 LTS), OpenJDK 11.0.33.1, Apache Hadoop 3.3.6, Apache Spark 3.5.3 (PySpark), Python 3.12.3, Plotly 7.2.0, Streamlit, Google Antigravity IDE.

---

## 2. Abstract

Social media platforms generate continuous, unstructured customer feedback that traditional single-machine spreadsheets and basic scripts cannot store or analyze reliably at scale. This project presents a genuine, end-to-end Big Data analytics system built on **Apache Hadoop 3.3.6 (HDFS)** and **Apache Spark 3.5.3 (PySpark)** to analyze the **Twitter US Airline Sentiment** dataset (`Tweets.csv`). Raw tweets (`14,640` records, `3,421,431` bytes) are ingested into real pseudo-distributed HDFS storage (`/social_media_sentiment/raw/Tweets.csv`) and validated via SHA-256 checksums. PySpark reads directly from HDFS using an explicit `StructType` schema with multiline CSV handling, removes `155` duplicate `tweet_id` records to yield `14,485` unique tweets, normalizes noisy social media text while preserving original tweet text, tokenizes and removes stopwords, and executes five distributed analytical operations. Overall ground-truth results reveal `62.71%` (`9,084`) negative, `21.18%` (`3,068`) neutral, and `16.11%` (`2,333`) positive sentiment, with **US Airways** (`77.69%` negative) and **Customer Service Issue** (`31.73%` of negative tweets) representing the primary pain points. Transparent AI-assisted optimization reduced end-to-end pipeline runtime from `36.281s` to `28.493s` (`21.5%` faster) with bit-for-bit identical SHA-256 analytical outputs. Finally, an interactive **Plotly and Streamlit** dashboard (`dashboard/app.py`) delivers KPI cards, six interactive charts, dynamic filters, and real data-backed insights.

---

## 3. Introduction

Airlines receive thousands of public mentions daily regarding flight delays, cancellations, baggage handling, and customer service. Analyzing these tweets transforms unstructured social noise into measurable service-quality indicators. However, social media data presents distinct engineering challenges: embedded line breaks inside quoted tweets, duplicate records, URLs, `@mentions`, HTML entities (`&amp;`), missing metadata, and class imbalance. To address these challenges authentically rather than with in-memory toy scripts, this project pairs **Hadoop HDFS** for fault-tolerant distributed storage with **Apache Spark (PySpark)** for distributed cleaning and analytical aggregation, **AI-assisted development** for code quality and optimization, and **Plotly + Streamlit** for interactive visualization.

---

## 4. Problem Statement

Traditional desktop data tools struggle to enforce schemas, parse multiline social media text reliably, decouple storage from compute, and serve interactive filtered views without manually pre-aggregating results. Furthermore, academic demonstrations often simulate Hadoop or hardcode summary metrics rather than building real pipelines. Our problem statement is to design, implement, optimize, test, and document a **100% genuine Big Data sentiment analysis pipeline** on a Windows laptop using real **Hadoop HDFS**, **PySpark**, **transparent AI assistance**, and an **interactive Plotly/Streamlit dashboard** over the Twitter US Airline Sentiment dataset (`Tweets.csv`).

---

## 5. Objectives

1. Configure and operate a genuine **Apache Hadoop HDFS** environment and execute full file lifecycle operations (`mkdir`, `put`, `ls`, `du`, `stat`, `head`, `cp`, `get`, and SHA-256 verification).
2. Connect **Apache Spark (PySpark)** directly to HDFS (`hdfs://localhost:9000`) to read `Tweets.csv` with explicit schema enforcement and multiline parsing.
3. Implement modular PySpark data cleaning and NLP preprocessing (null handling, deduplication, empty-tweet filtering, text normalization preserving `original_text`, sentiment standardization, date/time extraction, tokenization, and stopword removal).
4. Execute at least three—and in our implementation **five**—meaningful analytical operations on ground-truth sentiment labels and store processed outputs back in HDFS in columnar Parquet format.
5. Apply and rigorously verify **AI-assisted PySpark optimizations** without changing analytical correctness.
6. Build and test an interactive **Plotly + Streamlit** dashboard (`dashboard/app.py`) driven strictly by PySpark outputs.

---

## 6. Existing System and Proposed System

### Existing System Limitations
- Single-node in-memory CSV scripts (`pandas` alone) fail when datasets grow beyond RAM and do not separate distributed storage from compute.
- Naive CSV readers split multiline tweets across corrupted rows.
- Static charts cannot filter simultaneously by airline, sentiment, and date range.

### Proposed System Advantages
- **Genuine Distributed Storage**: `Tweets.csv`, cleaned Parquet datasets, and analytical summaries reside in **Hadoop HDFS**.
- **Distributed Processing**: **PySpark 3.5.3** performs single-pass schema ingestion, native JVM regex cleaning, `Window` deduplication, Spark MLlib tokenization/stopword removal, and columnar Parquet writes.
- **Verified AI Optimization**: Eliminates redundant HDFS re-reads and shuffle joins with measured `21.5%` runtime reduction and identical SHA-256 output hashes.
- **Interactive Analytics**: **Streamlit + Plotly** updates 5 KPI cards, 6 interactive charts, and dynamic insights across Airline, Sentiment, and Date filters.

---

## 7. Technologies Used

| Component | Version / Detail | Purpose |
| :--- | :--- | :--- |
| **Host OS & Virtualization** | Windows 10/11 + **WSL2 (Ubuntu 24.04.4 LTS)** | Genuine Linux POSIX runtime for Hadoop & Spark |
| **Java Runtime** | **OpenJDK 11.0.33.1** | Required JVM for Hadoop 3.3.6 & Spark 3.5.3 |
| **Big Data Storage** | **Apache Hadoop 3.3.6** (`NameNode`, `DataNode`, `SecondaryNameNode`) | Distributed storage at `hdfs://localhost:9000` |
| **Distributed Processing** | **Apache Spark 3.5.3** (`PySpark 3.5.3`, Scala `2.12.18`) | Ingestion, cleaning, NLP tokenization, analytics, Parquet I/O |
| **Programming Language** | **Python 3.12.3** (`.venv` in WSL2) / **Python 3.13.5** (Windows) | Modular application code & testing |
| **Visualization & UI** | **Plotly 7.2.0 / 6.5.2** & **Streamlit** | Interactive charts, KPIs, and web dashboard |
| **Testing & Validation** | **pytest**, **Streamlit AppTest**, `pyarrow`, `pandas` | Unit tests, live HDFS integration tests, cross-validation |
| **AI Assistant & IDE** | **Google Antigravity** (plus ChatGPT log support) | Code generation, debugging, and measured optimization |

---

## 8. System Architecture

```mermaid
flowchart TD
    A["Local Raw Dataset: data/raw/Tweets.csv (3,421,431 bytes)"] -->|"hdfs dfs -put"| B["Hadoop HDFS: /social_media_sentiment/raw/Tweets.csv"]
    B -->|"PySpark Explicit StructType + multiLine=True"| C["src/ingestion/hdfs_reader.py"]
    C -->|"Nulls, Window Dedup, Text Clean, Tokenize, Stopwords"| D["src/preprocessing/tweet_cleaner.py"]
    D -->|"Parquet Write"| E["Hadoop HDFS: /social_media_sentiment/processed/cleaned_tweets.parquet"]
    D -->|"5 Analytical Operations + Detailed Summaries"| F["src/analytics/sentiment_analyzer.py"]
    F -->|"Parquet + CSV Exports"| G["HDFS /output/*.parquet & local data/processed/"]
    F -->|"Count, Null, % Sum & Pandas Cross-Check"| H["src/analytics/validator.py"]
    G -->|"Reads Real PySpark Outputs"| I["src/visualization/dashboard_charts.py + dashboard/app.py"]
```

---

## 9. Dataset Description

- **Dataset**: Twitter US Airline Sentiment (`Tweets.csv`), downloaded from Hugging Face (`osanseviero/twitter-airline-sentiment`) to `data/raw/Tweets.csv`.
- **File Size**: `3,421,431` bytes (`3.2629 MB`).
- **Dimensions**: `14,640` rows × `15` columns (`tweet_id`, `airline_sentiment`, `airline_sentiment_confidence`, `negativereason`, `negativereason_confidence`, `airline`, `airline_sentiment_gold`, `name`, `negativereason_gold`, `retweet_count`, `text`, `tweet_coord`, `tweet_created`, `tweet_location`, `user_timezone`).
- **Airlines Covered (Raw Counts)**: United (`3,822`), US Airways (`2,913`), American (`2,759`), Southwest (`2,420`), Delta (`2,222`), Virgin America (`504`).
- **Data Quality Findings (`src/ingestion/inspect_dataset.py`)**:
  - Missing values: `negativereason` (`5,462` / `37.31%`), `negativereason_confidence` (`4,118` / `28.13%`), `tweet_location` (`4,733` / `32.33%`), `user_timezone` (`4,820` / `32.92%`), `tweet_coord` (`13,621` / `93.04%`), `airline_sentiment_gold` (`99.73%`), `negativereason_gold` (`99.78%`).
  - Duplicates: `36` exact duplicate rows and `155` duplicate `tweet_id` records (all `14,640` raw tweets were non-empty, length `12–186` chars, avg `103.82` chars).

---

## 10. Hadoop HDFS Implementation

- **Configuration Files**:
  - `hadoop/conf/core-site.xml`: Sets `fs.defaultFS=hdfs://localhost:9000` and persistent `hadoop.tmp.dir=/var/lib/hadoop/tmp`.
  - `hadoop/conf/hdfs-site.xml`: Sets `dfs.replication=1`, persistent `dfs.namenode.name.dir`, `dfs.datanode.data.dir`, and NameNode Web UI (`localhost:9870`).
  - `hadoop/conf/` & `hadoop-env.sh`: Configured with `JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64` and systemd-enabled passwordless SSH to `localhost`.
- **HDFS Directories Created**: `/social_media_sentiment/raw`, `/social_media_sentiment/processed`, `/social_media_sentiment/output`.
- **Verified Operations (`hadoop/scripts/hdfs_operations.sh`)**:
  - `jps` confirmed `NameNode`, `DataNode`, `SecondaryNameNode`; `hdfs dfsadmin -report` confirmed `1` live DataNode (`127.0.0.1:9866`), `Safe mode is OFF`.
  - `hdfs dfs -put` uploaded `Tweets.csv` (`3,421,431` bytes, `3.3 M`, replication `1`, blocksize `128 MB`).
  - `hdfs dfs -head` read the CSV header and initial tweet rows directly from HDFS.
  - `hdfs dfs -cp` copied to `/social_media_sentiment/processed/Tweets_copy.csv`; `hdfs dfs -get` retrieved to `data/samples/Tweets_retrieved_from_hdfs.csv`.
  - **Integrity Verification**: Original bytes (`3421431`) == HDFS bytes (`3421431`) == Retrieved bytes (`3421431`), and SHA-256 hashes matched identically (`ea94b23f41892b290dec3330bb8cf9cb6b8bc669eaae5f3a84c40f7b0de8f15e`). NameNode Web UI (`http://localhost:9870/`) responded `HTTP 302`.

---

## 11. PySpark Data Cleaning and Transformations

Implemented modularly in `src/ingestion/hdfs_reader.py` and `src/preprocessing/tweet_cleaner.py`:
1. **Explicit Schema & Multiline Read**: `get_tweets_schema()` + `multiLine=True`, `quote='"'`, `escape='"'`, `mode="PERMISSIVE"`.
2. **Missing Value Handling**: Filled nulls in `negativereason` (`"None"`), `airline`/`tweet_location`/`user_timezone` (`"Unknown"`), and numeric confidences/retweets (`0.0`/`0`).
3. **Deduplication**: `dropDuplicates()` removed `36` exact duplicates (`14,640 -> 14,604`); deterministic `Window.partitionBy("tweet_id")` ordered by descending `airline_sentiment_confidence` removed `119` remaining duplicate tweet IDs (`14,604 -> 14,485`).
4. **Empty Tweet Filtering**: Filtered null/whitespace-only tweets (`14,485` retained).
5. **Text Normalization (Original Preserved)**: Kept `original_text` untouched while creating `cleaned_text` (HTML entity decoding, URL and `@mention` stripping, lowercasing, non-letter stripping, whitespace normalization).
6. **Consistent Sentiment Categories**: Normalized `airline_sentiment` to `Positive`, `Negative`, and `Neutral` (`sentiment_category`).
7. **Date & Time Extraction**: Parsed `tweet_created` (`yyyy-MM-dd HH:mm:ss Z`) into `tweet_timestamp`, `tweet_date`, `tweet_time`, and `tweet_hour`.
8. **Tokenization & Stopword Removal**: Applied `RegexTokenizer` (`minTokenLength=2`) and `StopWordsRemover` (English + Twitter noise tokens `amp`, `rt`, `im`, `dont`, `cant`, `ive`) producing `filtered_tokens`.

---

## 12. Analytical Operations and Results

All five ground-truth analytical operations (`src/analytics/sentiment_analyzer.py`) executed on the `14,485` cleaned tweets in HDFS:

### 1. Overall Sentiment Distribution
| Sentiment Category | Tweet Count | Percentage |
| :--- | :---: | :---: |
| **Negative** | `9,084` | `62.71%` |
| **Neutral** | `3,068` | `21.18%` |
| **Positive** | `2,333` | `16.11%` |
| **Total** | **`14,485`** | **`100.00%`** |

### 2. Airline-Wise Sentiment Comparison
| Airline | Total Tweets | Negative (%) | Neutral (%) | Positive (%) |
| :--- | :---: | :---: | :---: | :---: |
| **United** | `3,822` | `2,633` (`68.89%`) | `697` (`18.24%`) | `492` (`12.87%`) |
| **US Airways** | `2,913` | `2,263` (`77.69%`) | `381` (`13.08%`) | `269` (`9.23%`) |
| **American** | `2,604` | `1,866` (`71.66%`) | `432` (`16.59%`) | `306` (`11.75%`) |
| **Southwest** | `2,420` | `1,186` (`49.01%`) | `664` (`27.44%`) | `570` (`23.55%`) |
| **Delta** | `2,222` | `955` (`42.98%`) | `723` (`32.54%`) | `544` (`24.48%`) |
| **Virgin America** | `504` | `181` (`35.91%`) | `171` (`33.93%`) | `152` (`30.16%`) |

### 3. Most Frequently Discussed Words (Post-Stopword Removal)
- **Top Overall Words**: `flight` (`3,906`), `get` (`1,334`), `thanks` (`1,063`), `cancelled` (`1,043`), `service` (`959`), `help` (`864`), `time` (`786`), `customer` (`750`).
- **Top Positive Words**: `thanks` (`600`), `thank` (`452`).
- **Top Negative Words**: `flight` (`2,921`), `get` (`985`), `cancelled` (`909`), `service` (`744`), `hours` (`651`), `help` (`612`), `hold` (`608`), `customer` (`607`).

### 4. Negative Sentiment & Common Complaint Reasons (`9,084` Negative Tweets)
| Negative Reason | Complaint Count | Share of Negative (%) |
| :--- | :---: | :---: |
| `Customer Service Issue` | `2,882` | `31.73%` |
| `Late Flight` | `1,653` | `18.20%` |
| `Can't Tell` | `1,180` | `12.99%` |
| `Cancelled Flight` | `832` | `9.16%` |
| `Lost Luggage` | `718` | `7.90%` |
| `Bad Flight` | `573` | `6.31%` |
| `Flight Booking Problems` | `521` | `5.74%` |
| `Flight Attendant Complaints` | `475` | `5.23%` |
| `longlines` | `176` | `1.94%` |
| `Damaged Luggage` | `74` | `0.81%` |

### 5. Sentiment Trends Over Time (`2015-02-17` to `2015-02-24`)
- Daily volume ranged from `953` tweets (`2015-02-17`, `57.92%` Negative) up to `3,511` tweets (`2015-02-23`, `66.70%` Negative).
- Negative sentiment share peaked on **`2015-02-22`** at **`72.91%`** (`1,741` of `2,388` tweets).

---

## 13. AI-Assisted Development and Prompts

Full prompt records, code diffs, errors, and verification outputs are documented in [AI_Assistance_Documentation.md](../AI_Assistance_Documentation.md) and [AI_ASSISTANCE_LOG.md](AI_ASSISTANCE_LOG.md). Key verified improvements:
- **Caching & Deduplication Optimization (`tweet_cleaner.py`)**: Persisted `raw_df`, `exact_dedup`, `id_dedup`, and `df_final` and unpersisted intermediates, cutting cleaning time from `14.203s` to `8.171s` (`42.5%` faster).
- **Single-Pass Window Aggregations (`sentiment_analyzer.py`)**: Replaced shuffle joins and double scans with `Window.partitionBy(...)` and cached grouped totals, eliminating all 16 `WARN WindowExec` warnings.
- **Total End-to-End Speedup**: Measured runtime dropped from **`36.281s` to `28.493s` (`21.5%` faster)** with **`HASH_EQUIVALENCE_VERIFIED=True`** across all 7 analytical output tables.

---

## 14. Dashboard Screenshots and Explanations

The interactive **Plotly + Streamlit** dashboard (`dashboard/app.py`) reads directly from PySpark exports (`data/processed/airline_daily_sentiment.csv`, `word_frequency_detailed.parquet`, `negative_reasons_by_airline.csv`) and provides:
- **5 KPI Cards**: Total Tweets Analysed (`14,485`), Positive Tweets (`2,333`), Negative Tweets (`9,084`), Neutral Tweets (`3,068`), Positive Sentiment % (`16.11%`).
- **3 Sidebar Filters**: Airline multiselect, Sentiment category multiselect, and Date range picker (plus Top-N keywords slider and 100% stacked share toggle).
- **6 Interactive Plotly Visualizations**:
  1. Overall Sentiment Distribution Donut Chart
  2. Airline-Wise Sentiment Comparison (Grouped Bar)
  3. Airline Sentiment Composition (Stacked Bar with count / `%` toggle)
  4. Top Frequently Discussed Words (Horizontal Stacked Bar)
  5. Daily Sentiment Trends Over Time (Line Chart)
  6. Top Negative Complaint Reasons (Horizontal Bar)

*(Insert captured PNG screenshots here after capturing from `http://localhost:9870` and `http://localhost:8501`:)*
- `docs/evidence/hdfs/02_jps_namenode_ui.png` — Live HDFS NameNode, DataNode & Web UI
- `docs/evidence/pyspark/06_cleaning_and_analytics_tables.png` — PySpark HDFS processing output
- `docs/evidence/dashboard/08_dashboard_overview.png` — Streamlit KPI cards & top charts
- `docs/evidence/dashboard/09_dashboard_airline_topics_trends.png` — Filtered trends, keywords & complaint insights

---

## 15. Important Insights

1. **Overwhelming Negative Skew**: Over three-fifths (`62.71%`) of all airline mentions are negative, underscoring Twitter's role as an escalation channel for distressed travelers.
2. **Legacy Airline Polarization**: **US Airways (`77.69%`)**, **American (`71.66%`)**, and **United (`68.89%`)** show substantially higher complaint rates than **Virgin America (`35.91%`)** and **Delta (`42.98%`)**.
3. **Service & Delays Dominate**: **Customer Service Issue** (`31.73%`) and **Late Flight** (`18.20%`) account for `49.93%` of all negative tweets.
4. **Actionable Vocabulary**: Negative tweets concentrate around operational failure terms (`flight`, `cancelled`, `service`, `hours`, `hold`, `delayed`), whereas positive tweets center on gratitude (`thanks`, `thank`).

---

## 16. Testing and Validation

- **Unit & Functional Tests (`pytest tests/ -v`)**: Verified dataset inspection (`test_inspect_dataset.py`), PySpark cleaning/analytics/HDFS error handling (`test_phase3_spark.py`), dashboard KPIs/filters/charts/insights + Streamlit `AppTest` (`test_dashboard.py`), and live HDFS artifact presence (`tests/integration/test_e2e_pipeline.py`).
- **Task 6 Mathematical Validation (`data/processed/phase3_validation_report.json`)**:
  - `zero_nulls_in_required_columns`: `true` (`0` nulls across all 9 required columns)
  - `total_matches_cleaned`: `true` (`14,485 == 14,485`)
  - Percentage sums: `100.0%` overall, `100.01%` negative reasons, `100.0%` for each of the 6 airlines.
  - Independent pandas cross-check on `Virgin America` (`504` tweets): exact match (`Positive: 152, Neutral: 171, Negative: 181`).
- **Live End-to-End Workflow (`scripts/run_full_e2e_test.sh`)**: Verified HDFS startup, upload/checksum match, PySpark HDFS read/clean/analytics/save, `pytest`, and live `streamlit run` HTTP `200` (`ok`) health check (`logs/phase6_e2e_verification.log`).

---

## 17. Challenges Encountered

1. **Windows JDK 23 & Python 3.13 Incompatibility**: Resolved by deploying **OpenJDK 11** and **Python 3.12** inside **WSL2 Ubuntu 24.04**.
2. **WSL2 IPv6 Mirror Stalls & Ephemeral `/tmp`**: Resolved using IPv4 multi-stream `aria2c` into `/var/tmp` with immediate extraction.
3. **Hadoop CLI Failure on Spaces/Parentheses (`New folder (3)`)**: Resolved via clean POSIX symlink `~/airline_sentiment_analysis`.
4. **`hdfs dfs -cat | head` SIGPIPE under `pipefail`**: Replaced with `hdfs dfs -head`.
5. **Python 3.12 `distutils` Removal with PySpark 3.5.3**: Resolved by adding `setuptools>=69.0.0`.
6. **Spark `WindowExec` Unpartitioned Warnings**: Resolved by aggregating tiny `3`-row/`10`-row grouped summaries directly without unpartitioned `Window` specs.

---

## 18. Learning Outcomes and Reflection

See [REFLECTION.md](REFLECTION.md) for the full team reflection. Core takeaways include practical mastery of pseudo-distributed HDFS administration, Spark Catalyst/Parquet performance design, disciplined prompt-and-verify AI engineering, and building responsive Plotly/Streamlit analytics backed strictly by verified Big Data outputs.

---

## 19. Conclusion

This project successfully delivers a genuine, modular, and thoroughly tested Big Data sentiment analysis platform built on **Hadoop 3.3.6 HDFS**, **Apache Spark 3.5.3 (PySpark)**, **Plotly**, and **Streamlit**. Every stage—from raw `Tweets.csv` ingestion and SHA-256 HDFS verification to distributed cleaning, five analytical aggregations, AI-assisted performance optimization, and interactive dashboard filtering—operates on real data with reproducible automated verification.

---

## 20. References

1. Apache Hadoop 3.3.6 Documentation — HDFS Architecture & Commands: https://hadoop.apache.org/docs/r3.3.6/
2. Apache Spark 3.5.3 Documentation — Spark SQL, DataFrames & MLlib: https://spark.apache.org/docs/3.5.3/
3. Twitter US Airline Sentiment Dataset (`Tweets.csv`): https://huggingface.co/datasets/osanseviero/twitter-airline-sentiment
4. Plotly Python Open Source Graphing Library: https://plotly.com/python/
5. Streamlit Documentation & AppTest Framework: https://docs.streamlit.io/
