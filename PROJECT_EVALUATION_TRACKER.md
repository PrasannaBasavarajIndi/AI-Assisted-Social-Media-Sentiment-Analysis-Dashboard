# Project Evaluation Tracker
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

- **Project Root**: `airline_sentiment_analysis/`
- **Dataset**: Twitter US Airline Sentiment (`Tweets.csv`)
- **Team Size**: 5 Members
- **Total Marks**: **30 Marks**
- **Current Project Stage**: Phase 6 Completed (All Code, Live HDFS/PySpark/Dashboard E2E Tests, 20-Section Report, Reflection, Team Contribution & Video Script Ready; Pending User Screenshots & Video Recording)

> **Tracking Rule**: Status values are strictly **`Not Started`**, **`In Progress`**, or **`Completed`**. Never mark an item `Completed` without real executed output, passing tests, or saved screenshot/file evidence.

---

## 1. Marks & Status Summary Scorecard

| # | Evaluation Criterion | Max Marks | Marks Earned (Self-Check) | Status | Primary Owner(s) | Evidence Folder / File |
| :---: | :--- | :---: | :---: | :--- | :--- | :--- |
| **1** | **Hadoop HDFS** | 5 | 0 / 5 *(awaiting screenshots)* | `In Progress` | Member 1 (All assist) | `hadoop/`, `logs/phase2_hdfs_operations.log`, `docs/evidence/hdfs/` |
| **2** | **Apache Spark / PySpark** | 8 | 0 / 8 *(Phase 3 verified; Phase 4 ML & screenshots pending)* | `In Progress` | Members 2, 3, 4 | `src/`, `logs/phase3_pyspark_pipeline.log`, `data/processed/` |
| **3** | **AI Assistance** | 5 | 0 / 5 *(Antigravity documented & verified; ChatGPT log slot ready)* | `In Progress` | Member 3 (All log prompts) | `AI_Assistance_Documentation.md`, `docs/AI_ASSISTANCE_LOG.md` |
| **4** | **Interactive Dashboard (Plotly / Streamlit)** | 7 | 0 / 7 *(code & tests verified; screenshots pending)* | `In Progress` | Member 5 | `dashboard/app.py`, `src/visualization/`, `docs/evidence/dashboard/` |
| **5** | **Report, Reflection & Video** | 5 | 0 / 5 *(docs & script complete; video recording pending)* | `In Progress` | Member 5 (All contribute) | `docs/FINAL_PROJECT_REPORT.md`, `docs/REFLECTION.md`, `docs/VIDEO_PRESENTATION_SCRIPT.md`, `docs/video/` |
| — | **TOTAL** | **30** | **0 / 30** | `Not Started` | **Team of 5** | — |

*(Note: Phase 1 foundational planning, folder creation, Windows compatibility audit, `README.md`, `requirements.txt`, `ARCHITECTURE.md`, `INSTALLATION_CHECKLIST.md`, `PROJECT_REQUIREMENTS.md`, and this tracker are complete; execution of the 5 graded deliverables begins in Phase 2 upon approval.)*

---

## 2. Detailed Rubric & Evidence Checklist

### Criterion 1: Hadoop HDFS — **5 Marks** (`Status: In Progress — Terminal Execution Verified; Screenshots Pending`)

| ID | Requirement / Task | Target Phase | Owner | Evidence Required | Status |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **HDFS-1** | Install & configure genuine Hadoop 3.3.6 in WSL2 Ubuntu (`core-site.xml`, `hdfs-site.xml`, SSH localhost) | Phase 2 | Member 1 | Config files in `hadoop/conf/` + screenshot of `hadoop version` | `In Progress` *(configured & verified in CLI; screenshot pending)* |
| **HDFS-2** | Format NameNode (`hdfs namenode -format`) & start HDFS daemons (`start-dfs.sh`) | Phase 2 | Member 1 | Screenshot of `jps` showing `NameNode`, `DataNode`, `SecondaryNameNode` + Web UI (`localhost:9870`) | `In Progress` *(daemons & HTTP 302 verified; screenshot pending)* |
| **HDFS-3** | Create HDFS project directories (`/social_media_sentiment/raw`, `/processed`, `/output`) | Phase 2 | Member 1 | Terminal output + screenshot of `hdfs dfs -ls /social_media_sentiment` | `In Progress` *(verified in `logs/phase2_hdfs_operations.log`; screenshot pending)* |
| **HDFS-4** | Upload real `Tweets.csv` dataset (`hdfs dfs -put`) and verify listing/size (`hdfs dfs -ls -h`) | Phase 2 | Member 1 | Terminal output + screenshot showing non-zero `Tweets.csv` (`3,421,431` bytes) in HDFS | `In Progress` *(verified in `logs/phase2_hdfs_operations.log`; screenshot pending)* |
| **HDFS-5** | Read & inspect file directly from HDFS (`hdfs dfs -head`, `hdfs dfs -stat`) | Phase 2 | Member 1 | Terminal output + screenshot showing actual CSV header & rows from HDFS | `In Progress` *(verified in `logs/phase2_hdfs_operations.log`; screenshot pending)* |
| **HDFS-6** | Retrieve data back from HDFS (`hdfs dfs -get`) and verify integrity (byte & SHA-256 match) | Phase 2 | Member 1 | Terminal output + screenshot verifying retrieved file (`data/samples/Tweets_retrieved_from_hdfs.csv`) matches source | `In Progress` *(verified in `logs/phase2_hdfs_operations.log`; screenshot pending)* |

---

### Criterion 2: PySpark Data Processing & Analytics — **8 Marks** (`Status: Not Started`)

| ID | Requirement / Task | Target Phase | Owner | Evidence Required | Status |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **SPK-1** | Build shared `SparkSession` utility configured with `fs.defaultFS=hdfs://localhost:9000` | Phase 3 | Member 2 | `src/utils/spark_session.py` + passing unit test | `Completed` |
| **SPK-2** | Read `Tweets.csv` from HDFS with explicit `StructType`, multiline CSV options, & corrupt-row checks | Phase 3 | Member 2 | `src/ingestion/hdfs_reader.py` + live HDFS read verified in `logs/phase3_pyspark_pipeline.log` | `Completed` |
| **SPK-3** | Clean tweet text (URLs, `@mentions`, HTML entities, whitespace), normalize timestamps, tokenize & remove stopwords | Phase 3 | Member 2 | `src/preprocessing/tweet_cleaner.py` + Parquet saved to `/social_media_sentiment/processed/cleaned_tweets.parquet` + unit tests | `Completed` |
| **SPK-4** | **Analytical Op 1**: Overall sentiment distribution (counts & % for Positive, Negative, Neutral) | Phase 3 | Member 4 | `src/analytics/sentiment_analyzer.py` + `/social_media_sentiment/output/sentiment_summary.parquet` + `data/processed/sentiment_summary.csv` | `Completed` |
| **SPK-5** | **Analytical Op 2**: Airline-wise sentiment breakdown & average confidence scores | Phase 3 | Member 4 | `src/analytics/sentiment_analyzer.py` + `/social_media_sentiment/output/airline_sentiment.parquet` + `data/processed/airline_sentiment.csv` | `Completed` |
| **SPK-6** | **Analytical Op 3**: Top `negativereason` complaint analysis overall & per airline | Phase 3 | Member 4 | `src/analytics/sentiment_analyzer.py` + `/social_media_sentiment/output/negative_reasons*.parquet` + `data/processed/negative_reasons*.csv` | `Completed` |
| **SPK-7** | **Analytical Op 4 & 5**: Frequent word extraction + temporal sentiment trends (`tweet_date`) | Phase 3 | Member 4 | `src/analytics/sentiment_analyzer.py` + `word_frequency_*.parquet` & `sentiment_trends.parquet` + Task 6 validation passed | `Completed` |
| **SPK-8** | AI-assisted Spark MLlib classification (TF-IDF + classifiers + VADER/Transformer comparison) | Phase 4 | Member 3 | `src/modeling/` modules + saved Spark model + real test accuracy/F1/confusion matrix | `Not Started` |

---

### Criterion 3: AI Assistance Documentation — **5 Marks** (`Status: Not Started`)

| ID | Requirement / Task | Target Phase | Owner | Evidence Required | Status |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **AI-1** | Create `AI_Assistance_Documentation.md` & `docs/AI_ASSISTANCE_LOG.md` tracking prompts, tool, & verification | Phases 2–4 | Member 3 | `AI_Assistance_Documentation.md` & `docs/AI_ASSISTANCE_LOG.md` | `Completed` |
| **AI-2** | Document **Code Generation** prompts (PySpark schema, cleaning pipeline, analytics, error handling) | Phases 2–6 | All (Lead: M3) | Exact prompt summaries + generated file links (plus team ChatGPT entries) | `In Progress` |
| **AI-3** | Document **Debugging** prompts (WSL2 IPv6, `/tmp` wipe, Hadoop path spaces, Python 3.12 `distutils`, `WindowExec` warning) | Phases 2–6 | All (Lead: M3) | Error traceback + AI diagnosis + exact code/config fix | `Completed` |
| **AI-4** | Document **Optimization** prompts & before/after benchmark verification | Phase 4 | Member 3 & 4 | `scripts/benchmark_phase4.py`, `phase4_benchmark_*.json` (`36.281s -> 28.493s`, identical SHA-256 hashes) | `Completed` |
| **AI-5** | Document **Verification** for each AI-assisted change | Phases 2–6 | Member 3 & 5 | `pytest tests/unit -v` (`4 passed`) + `HASH_EQUIVALENCE_VERIFIED=True` | `In Progress` |

---

### Criterion 4: Interactive Dashboard (Plotly / Streamlit) — **7 Marks** (`Status: In Progress — Dashboard & Tests Verified; Screenshots Pending`)

| ID | Requirement / Task | Target Phase | Owner | Evidence Required | Status |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **DASH-1** | Visualization 1: Overall Sentiment Distribution Donut chart + 5 KPI cards from real Spark summary | Phase 5 | Member 5 | `src/visualization/dashboard_charts.py` + `dashboard/app.py` + `test_dashboard.py` passed | `Completed` |
| **DASH-2** | Visualization 2 & 3: Airline-Wise Grouped Bar & Stacked Bar (% toggle) across all 6 airlines | Phase 5 | Member 5 | `build_airline_comparison_bar_chart`, `build_airline_stacked_bar_chart` + `pytest` passed | `Completed` |
| **DASH-3** | Visualization 4: Top Frequently Discussed Words horizontal stacked bar chart | Phase 5 | Member 5 | `build_word_frequency_chart` powered by `word_frequency_detailed.parquet` | `Completed` |
| **DASH-4** | Visualization 5 & 6: Daily Sentiment Trends Time-Series & Top Negative Complaint Reasons | Phase 5 | Member 5 | `build_sentiment_trend_chart` & `build_negative_reasons_chart` + dynamic insights | `Completed` |
| **DASH-5** | Unified Interactive Streamlit Dashboard (`dashboard/app.py`) with Airline/Sentiment/Date filters & screenshots | Phase 5 | Member 5 | `AppTest` + `STREAMLIT_HTTP=200` verified; save screenshots in `docs/evidence/dashboard/` | `In Progress` *(app verified; screenshots pending)* |

---

### Criterion 5: Report, Reflection & Video — **5 Marks** (`Status: In Progress — Written Deliverables Ready; Video Recording Pending`)

| ID | Requirement / Task | Target Phase | Owner | Evidence Required | Status |
| :--- | :--- | :---: | :---: | :--- | :--- |
| **REP-1** | Write complete 20-section technical report covering architecture, HDFS, PySpark, AI, & dashboard | Phase 6 | Member 5 (All) | [docs/FINAL_PROJECT_REPORT.md](docs/FINAL_PROJECT_REPORT.md) *(fill member names/roll nos. + embed screenshots)* | `Completed` |
| **REP-2** | Document learning outcomes & real challenges/fixes | Phase 6 | All Members | [docs/REFLECTION.md](docs/REFLECTION.md) & Section 17–18 of `FINAL_PROJECT_REPORT.md` | `Completed` |
| **REP-3** | Summarize AI contributions, team contributions, & actual dataset insights from `Tweets.csv` | Phase 6 | Member 3 & 4 | [AI_Assistance_Documentation.md](AI_Assistance_Documentation.md) & [docs/TEAM_CONTRIBUTION.md](docs/TEAM_CONTRIBUTION.md) | `Completed` |
| **REP-4** | Record 5–8 minute project demonstration video following script | Phase 6 | All (Lead: M5) | Script in [docs/VIDEO_PRESENTATION_SCRIPT.md](docs/VIDEO_PRESENTATION_SCRIPT.md); save `.mp4` in `docs/video/` | `In Progress` *(script ready; recording pending)* |

---

## 3. Evidence Organization Standard (For Phases 2–7)

When capturing screenshots during execution, store them cleanly under `docs/evidence/`:

```text
docs/evidence/
├── hdfs/
│   ├── 01_wsl_hadoop_spark_versions.png
│   ├── 02_hdfs_jps_namenode_ui.png
│   ├── 03_hdfs_mkdir_put_ls.png
│   └── 04_hdfs_cat_get_verify.png
├── pyspark/
│   ├── 05_ingestion_schema_parquet.png
│   ├── 06_preprocessing_cleaning.png
│   └── 07_analytics_mllib_outputs.png
└── dashboard/
    ├── 08_dashboard_overview.png
    └── 09_dashboard_airline_topics_trends.png
```
