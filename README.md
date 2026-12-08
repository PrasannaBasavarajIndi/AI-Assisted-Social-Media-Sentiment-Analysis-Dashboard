# AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

A genuine, end-to-end Big Data & NLP pipeline built with **Hadoop HDFS**, **Apache Spark (PySpark & Spark MLlib)**, **AI-assisted NLP**, and **Python Plotly** to analyze the **Twitter US Airline Sentiment** dataset (`Tweets.csv`).

> [!NOTE]
> **Workspace Placement**: This project is located inside `airline_sentiment_analysis/` so it stays completely isolated from the pre-existing files in the parent directory (`Case Study 7`).

---

## 1. Project Objectives

1. **Genuine Big Data Storage (Hadoop HDFS)**:
   - Ingest raw `Tweets.csv` into real Hadoop Distributed File System (HDFS) storage (`hdfs://localhost:9000/...`).
   - Store intermediate cleaned datasets, feature tables, model predictions, and aggregated outputs in HDFS using columnar **Parquet** format.
2. **Distributed Data Processing & Cleaning (Apache Spark / PySpark)**:
   - Read raw data directly from HDFS using PySpark DataFrames with explicit schema validation.
   - Clean tweet text (URLs, mentions, hashtags, punctuation, stopwords, normalization) at scale using Spark transformations and Spark SQL.
3. **AI-Assisted Sentiment Classification**:
   - Classify tweets into **Positive**, **Negative**, and **Neutral** sentiments using **Spark MLlib** pipelines (TF-IDF + Logistic Regression / Naive Bayes / LinearSVC) paired with **AI-assisted NLP** (NLTK VADER / pre-trained Transformer embeddings or inference) and evaluate with real confusion matrices, precision, recall, and F1-score.
4. **Analytical Insights & Topic/Trend Extraction**:
   - Measure overall sentiment distribution across airlines.
   - Identify airline-wise customer opinions and top negative complaint reasons (`negativereason`).
   - Extract frequently discussed topics/keywords (n-grams / TF-IDF terms) and temporal tweet sentiment trends (`tweet_created`).
5. **Interactive Visualization (Python Plotly)**:
   - Build interactive HTML charts and a multi-panel dashboard using **Plotly** from real Spark-aggregated results (zero hardcoded or simulated numbers).

---

## 2. Team Structure (5 Members)

| Member Role | Primary Ownership | Key Directories |
| :--- | :--- | :--- |
| **1. Big Data Infrastructure & HDFS Lead** | WSL2 / Hadoop HDFS setup, `hdfs dfs` ingestion, configuration | `hadoop/`, `scripts/` |
| **2. PySpark ETL & Preprocessing Lead** | Schema validation, Spark SQL cleaning, tokenization, Parquet storage | `src/ingestion/`, `src/preprocessing/` |
| **3. AI / Spark MLlib Modeling Lead** | Spark MLlib feature engineering, classifier training & evaluation, AI NLP comparison | `src/modeling/` |
| **4. Analytics & Topic/Trend Lead** | Airline-wise aggregations, negative reason breakdowns, n-gram topic & time-series trends | `src/analytics/` |
| **5. Visualization, Testing & Docs Lead** | Plotly interactive charts & dashboard, `pytest` unit/integration tests, documentation | `src/visualization/`, `tests/`, `docs/` |

---

## 3. Folder Structure

```text
airline_sentiment_analysis/
├── README.md                         # Project overview, objectives, team roles, & setup guide
├── requirements.txt                  # Python dependencies for PySpark, NLP, Plotly, & testing
├── .gitignore                        # Git ignore rules for datasets, logs, & Spark artifacts
├── config/                           # Configuration templates (HDFS URIs, Spark settings)
├── data/
│   ├── raw/                          # Place downloaded Tweets.csv here before HDFS upload
│   ├── processed/                    # Exported small CSV/Parquet summaries for Plotly
│   └── samples/                      # Schema reference files
├── docs/
│   ├── ARCHITECTURE.md               # End-to-end Big Data architecture & data flow
│   └── INSTALLATION_CHECKLIST.md     # Software audit, Windows issues, & WSL2 setup guide
├── hadoop/
│   ├── conf/                         # Pseudo-distributed HDFS XML templates (core-site, hdfs-site)
│   └── scripts/                      # HDFS formatting, daemon start, & upload scripts
├── src/
│   ├── utils/                        # Shared SparkSession factory, config loader, logging
│   ├── ingestion/                    # HDFS ingestion & PySpark schema verification
│   ├── preprocessing/                # Distributed text cleaning & NLP tokenization
│   ├── modeling/                     # Spark MLlib + AI-assisted sentiment classifiers
│   ├── analytics/                    # Airline sentiment, topic, & time-trend aggregations
│   └── visualization/                # Python Plotly charts & interactive HTML dashboard
├── scripts/                          # End-to-end pipeline & environment check scripts
├── tests/
│   ├── unit/                         # Unit tests for pure Python & PySpark transformations
│   └── integration/                  # End-to-end HDFS + Spark integration tests
├── logs/                             # Runtime logs
└── outputs/                          # Generated Plotly HTML dashboards & evaluation reports
```

---

## 4. Recommended Execution Environment (Windows 10/11)

Because **Apache Hadoop HDFS** is natively designed for Linux/POSIX systems and current host checks found **Java 23.0.1** and **Python 3.13.5** (both newer than the supported runtime matrix for Hadoop 3.3.x and PySpark 3.5.x), the most reliable genuine environment on Windows 10/11 is:

- **Windows 10/11 + WSL2 (Ubuntu 22.04 LTS)**
  - **Java**: OpenJDK 11 (`openjdk-11-jdk`) inside WSL2
  - **Hadoop**: Apache Hadoop **3.3.6** (genuine single-node pseudo-distributed HDFS)
  - **Apache Spark**: Apache Spark **3.5.3** (`spark-3.5.3-bin-hadoop3`)
  - **Python**: Python **3.10 or 3.11** virtual environment (`.venv`) with `pyspark==3.5.3` and `plotly`

> See [docs/INSTALLATION_CHECKLIST.md](docs/INSTALLATION_CHECKLIST.md) for the full Windows audit, exact compatibility breakdown, and step-by-step installation commands.

---

## 5. Setup & Execution Guide

1. **Prerequisites & WSL2 Setup**:
   Follow [docs/INSTALLATION_CHECKLIST.md](docs/INSTALLATION_CHECKLIST.md) (WSL2 Ubuntu + OpenJDK 11 + Hadoop 3.3.6 + Spark 3.5.3 + Python `.venv`).
2. **Run End-to-End Big Data Pipeline + Verification (WSL2)**:
   ```bash
   wsl -d Ubuntu -u prasanna -e bash ~/airline_sentiment_analysis/scripts/run_full_e2e_test.sh
   ```
3. **Launch Interactive Plotly & Streamlit Dashboard (Windows or WSL2)**:
   ```powershell
   cd "c:\Users\prasa\Desktop\New folder (3)\airline_sentiment_analysis"
   streamlit run dashboard/app.py
   ```
   Open **http://localhost:8501** in your browser.

---

## 6. Project Documentation & Deliverables Index

- **Architecture**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **Requirements & Evaluation Tracker**: [PROJECT_REQUIREMENTS.md](PROJECT_REQUIREMENTS.md), [PROJECT_EVALUATION_TRACKER.md](PROJECT_EVALUATION_TRACKER.md)
- **AI Assistance & Optimization**: [AI_Assistance_Documentation.md](AI_Assistance_Documentation.md)
- **Final Report, Reflection, Team & Video**: [docs/FINAL_PROJECT_REPORT.md](docs/FINAL_PROJECT_REPORT.md), [docs/REFLECTION.md](docs/REFLECTION.md), [docs/TEAM_CONTRIBUTION.md](docs/TEAM_CONTRIBUTION.md), [docs/VIDEO_PRESENTATION_SCRIPT.md](docs/VIDEO_PRESENTATION_SCRIPT.md)
- **Final Deliverables Checklist**: [docs/FINAL_DELIVERABLES_CHECKLIST.md](docs/FINAL_DELIVERABLES_CHECKLIST.md)
