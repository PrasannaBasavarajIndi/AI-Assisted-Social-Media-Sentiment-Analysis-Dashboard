# Project Requirements Document
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

- **Dataset**: Twitter US Airline Sentiment (`Tweets.csv`)
- **Team Size**: 5 Members
- **Environment**: Windows 10/11 Laptop (with recommended **WSL2 Ubuntu 22.04 LTS** for genuine Hadoop/Spark) + **Google Antigravity IDE**
- **Total Evaluation Marks**: **30 Marks**

---

## 1. Core Engineering & Academic Integrity Rules

1. **Genuine Execution Only**: All Hadoop HDFS commands, PySpark jobs, AI/ML models, and dashboard outputs must execute on real data (`Tweets.csv`). No simulated HDFS, mocked Spark DataFrames in production scripts, fake numbers, or fabricated metrics.
2. **Beginner-Friendly, Modular Code**: Organize Python/PySpark modules cleanly under `src/` with clear docstrings, type hints where helpful, readable variable names, and inline explanations of non-obvious logic.
3. **Verify Every Module**: Every module must have unit or integration tests under `tests/` and pass verification before advancing to the next phase.
4. **Equal 5-Member Ownership**: Every team member owns concrete technical modules, verification tasks, and final presentation/report deliverables.

---

## 2. Mandatory College Evaluation Requirements (30 Marks)

### Requirement 1: Hadoop HDFS — **5 Marks**
- **Objective**: Demonstrate genuine distributed storage setup and file lifecycle operations on Apache Hadoop HDFS (`hdfs://localhost:9000`).
- **Mandatory Capabilities**:
  1. Genuine Hadoop setup and daemon verification (`NameNode`, `DataNode`, `SecondaryNameNode` via `jps` and HDFS NameNode Web UI).
  2. HDFS directory creation (`hdfs dfs -mkdir -p /airline_sentiment/raw ...`).
  3. Dataset upload (`hdfs dfs -put data/raw/Tweets.csv /airline_sentiment/raw/Tweets.csv`).
  4. Directory and file listing (`hdfs dfs -ls -h /airline_sentiment/...`).
  5. Reading data directly from HDFS (`hdfs dfs -head`, `hdfs dfs -cat ... | head`, `hdfs dfs -count`).
  6. Retrieving files back from HDFS to local storage (`hdfs dfs -get ...`) and verifying file integrity (byte count / line count / checksum).
- **Required Evidence**: Saved terminal & HDFS Web UI screenshots stored in `docs/evidence/hdfs/` and documented command logs.

---

### Requirement 2: Apache Spark / PySpark — **8 Marks**
- **Objective**: Process `Tweets.csv` stored in HDFS using PySpark DataFrames, Spark SQL, and Spark MLlib.
- **Mandatory Capabilities**:
  1. **Read Directly from HDFS**: Load `hdfs://localhost:9000/airline_sentiment/raw/Tweets.csv` with an explicit `StructType` schema and multiline CSV handling (`multiLine=True`, `escape='"'`), logging any corrupt/malformed rows.
  2. **Clean & Transform Tweets**:
     - Handle nulls (`negativereason`, `tweet_location`, `airline_sentiment_confidence`).
     - Clean raw tweet text (strip URLs, `@mentions`, HTML entities, extra whitespace, normalize case).
     - Tokenize text and remove stopwords using PySpark MLlib (`RegexTokenizer`, `StopWordsRemover`).
     - Parse `tweet_created` into standardized timestamps (`date`, `hour`) and write cleaned Parquet back to HDFS (`/airline_sentiment/processed/`).
  3. **Perform at Least 3 Meaningful Analytical Operations** (Target: **5 operations**):
     - **Analysis 1 — Overall Sentiment Distribution**: Count and percentage share of `positive`, `negative`, and `neutral` tweets.
     - **Analysis 2 — Airline-Wise Sentiment Comparison**: Per-airline sentiment counts, negative rate %, and average annotator confidence.
     - **Analysis 3 — Negative Complaint Reason Breakdown (`negativereason`)**: Top complaint drivers overall and per airline.
     - **Analysis 4 — Frequently Discussed Topics & Keywords**: Distributed unigram/bigram frequency analysis per sentiment class.
     - **Analysis 5 — Temporal Sentiment Trends**: Daily and hourly tweet volume and sentiment shifts across `tweet_created`.
  4. **AI-Assisted Sentiment Classification (Spark MLlib + NLP)**:
     - Train and evaluate genuine Spark MLlib classifiers (TF-IDF + Logistic Regression / Naive Bayes / LinearSVC) on a real train/test split and compare with AI-assisted NLP (VADER / Transformer sentiment signal).
- **Required Evidence**: Modular code in `src/ingestion/`, `src/preprocessing/`, `src/modeling/`, `src/analytics/`, passing `pytest` tests, Spark job output logs, and exported summary tables in `data/processed/`.

---

### Requirement 3: AI Assistance — **5 Marks**
- **Objective**: Use AI (Google Antigravity) transparently and effectively for **PySpark code generation**, **debugging**, and **optimization**, with full traceability.
- **Mandatory Capabilities**:
  1. **Code Generation**: Document real prompts used to scaffold or write PySpark schemas, cleaning pipelines, Spark MLlib pipelines, and Plotly visualization scripts.
  2. **Debugging**: Record real errors encountered (e.g., Windows JDK 23 / Python 3.13 incompatibility, multiline CSV parsing shifts, HDFS connection errors, Spark memory/serialization issues), the AI-assisted root-cause diagnosis, and the applied fix.
  3. **Optimization**: Document concrete performance/code improvements guided by AI (e.g., switching raw CSV reads to columnar Parquet in HDFS, explicit `StructType` schema instead of expensive `inferSchema=True` scans, avoiding Python UDF overhead in favor of native `pyspark.sql.functions`, caching reused DataFrames).
  4. **Verification**: Show actual before/after verification (`pytest` pass outputs, execution timing/log checks, or row-count assertions) proving every AI-assisted change works genuinely.
- **Required Evidence**: Maintained log in `docs/AI_ASSISTANCE_LOG.md` (to be created and populated from Phase 2 onward) with exact prompts, diffs/changes, and verification outputs.

---

### Requirement 4: Interactive Dashboard (Plotly / Streamlit) — **7 Marks**
- **Objective**: Build an interactive dashboard using **Python Plotly** (and optionally **Streamlit** wrapping the Plotly figures) powered strictly by real Spark-exported outputs in `data/processed/`.
- **Mandatory Capabilities**:
  1. **At Least 3 Interactive Visualizations** (Target: **5–6 interactive charts**):
     - Overall Sentiment Distribution (Donut / Bar Chart with counts & percentages).
     - Airline-Wise Sentiment Breakdown (Grouped/Stacked Bar Chart across all 6 US airlines).
     - Top Negative Complaint Reasons by Airline (Heatmap or Horizontal Bar Chart).
     - Frequent Topics / Top Bigrams per Sentiment Class (Interactive Bar Chart).
     - Temporal Sentiment Trend (`tweet_created` Timeline Line Chart).
     - Model Performance & Confusion Matrix Heatmap (Spark MLlib vs. AI NLP).
  2. **Meaningful Insights**: Display clear, data-backed analytical takeaways directly derived from the computed `Tweets.csv` summaries (zero hardcoded/guessed percentages).
  3. **Interactive Filtering**: Hover tooltips, airline/sentiment filtering or dropdowns, and clean standalone HTML export (`outputs/`) plus optional local Streamlit dashboard (`streamlit run`).
- **Required Evidence**: Visualization modules in `src/visualization/`, generated HTML dashboard in `outputs/`, and dashboard screenshots in `docs/evidence/dashboard/`.

---

### Requirement 5: Final Report, Reflection, and Demonstration Video — **5 Marks**
- **Objective**: Deliver complete academic documentation, honest reflection, and a working walkthrough video.
- **Mandatory Deliverables**:
  1. **Complete Project Report**: Problem statement, Big Data architecture, HDFS setup, PySpark transformations, ML/AI methodology, real dataset insights, and visual results.
  2. **Learning Outcomes**: Technical takeaways across HDFS, distributed Spark transformations, MLlib, and interactive analytics.
  3. **Challenges & Solutions**: Real roadblocks (Windows Java 23 / Python 3.13 / WSL2 setup, tweet text parsing, class imbalance) and how they were resolved.
  4. **AI Contributions Summary**: Honest summary of where Google Antigravity accelerated development, what required human verification, and documented prompt/debug evidence.
  5. **Dataset Insights**: Key business and customer-experience findings from the Twitter US Airline Sentiment dataset.
  6. **Project Demonstration Video**: Screen-recorded walkthrough showing live HDFS daemons/commands, PySpark execution on HDFS data, interactive Plotly/Streamlit dashboard, and team explanation.
- **Required Evidence**: Final report document in `docs/FINAL_REPORT.md` (or exported PDF/DOCX), reflection section, and recorded demonstration video link/file reference.

---

## 3. Five-Member Team Responsibility Matrix

| Member | Primary Role | Technical Modules Owned | Evaluation Criteria Owned (Evidence) |
| :--- | :--- | :--- | :--- |
| **Member 1** | **Infrastructure & HDFS Lead** | WSL2 Ubuntu setup, Hadoop 3.3.6 configuration (`hadoop/conf/`, `hadoop/scripts/`), HDFS lifecycle scripts | **HDFS (5 marks)**: HDFS setup, `mkdir`/`put`/`ls`/`cat`/`get`, daemon & Web UI screenshots |
| **Member 2** | **PySpark ETL & Preprocessing Lead** | `src/utils/`, `src/ingestion/`, `src/preprocessing/`, schema & multiline CSV validation, Parquet export | **PySpark (part of 8 marks)**: HDFS read, text cleaning, tokenization, unit tests (`tests/unit/`) |
| **Member 3** | **AI / Spark MLlib Modeling Lead** | `src/modeling/`, Spark MLlib TF-IDF + classifiers, VADER/Transformer NLP comparison, `docs/AI_ASSISTANCE_LOG.md` | **AI Assistance (5 marks)** & ML evaluation: Prompt/debug/optimization log + model verification |
| **Member 4** | **Spark Analytics & Insights Lead** | `src/analytics/`, 5 Spark SQL analytical operations (airline, complaint reasons, topics, time trends), `tests/integration/` | **PySpark Analytics (part of 8 marks)**: Genuine analytical tables & dataset insights |
| **Member 5** | **Dashboard, Testing & Report Lead** | `src/visualization/`, Plotly/Streamlit dashboard (`outputs/`), `pytest` coordination, `docs/FINAL_REPORT.md`, video compilation | **Dashboard (7 marks)** & **Report/Reflection/Video (5 marks)**: Interactive charts, report, demo video |

---

## 4. Non-Functional & Quality Requirements

- **Reproducibility**: All paths, HDFS URIs, and Spark settings centralized in `config/`.
- **Error Transparency**: No silent `try/except` blocks swallowing errors or hiding Spark/Hadoop warnings.
- **Documentation Integrity**: Keep [README.md](README.md), [ARCHITECTURE.md](docs/ARCHITECTURE.md), [INSTALLATION_CHECKLIST.md](docs/INSTALLATION_CHECKLIST.md), and [PROJECT_EVALUATION_TRACKER.md](PROJECT_EVALUATION_TRACKER.md) synchronized as each phase completes.
