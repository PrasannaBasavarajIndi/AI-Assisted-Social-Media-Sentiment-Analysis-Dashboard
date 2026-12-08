# Project Architecture Document
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

---

## 1. Architectural Overview

This project implements a **genuine multi-layer Big Data analytics pipeline** rather than an in-memory pandas-only script. Every stage preserves clear data boundaries between distributed storage (**Hadoop HDFS**), distributed compute (**Apache Spark / PySpark**), **AI-assisted NLP modeling**, and interactive **Plotly visualization**.

```mermaid
flowchart TD
    A["Local Staging: data/raw/Tweets.csv"] -->|"Phase 2: hdfs dfs -put"| B["Hadoop HDFS (/airline_sentiment/raw/Tweets.csv)"]
    B -->|"Phase 2: PySpark CSV Reader + Schema Validation"| C["HDFS Raw Parquet (/airline_sentiment/staging/tweets_validated.parquet)"]
    C -->|"Phase 3: PySpark Text Cleaning, Tokenization & Stopwords"| D["HDFS Cleaned Parquet (/airline_sentiment/processed/tweets_clean.parquet)"]
    D -->|"Phase 4: Spark MLlib TF-IDF + Classifiers & AI NLP"| E["HDFS Predictions & Metrics (/airline_sentiment/models/ & /predictions/)"]
    E -->|"Phase 5: Spark SQL Aggregations (Airline, Topic, Time Trend)"| F["HDFS & Local Summary Exports (data/processed/*.parquet / .csv)"]
    F -->|"Phase 6: Python Plotly"| G["Interactive HTML Dashboard (outputs/sentiment_dashboard.html)"]
```

---

## 2. Dataset Specification (`Tweets.csv`)

The **Twitter US Airline Sentiment** dataset contains real tweets directed at major US airlines (American, Delta, Southwest, United, US Airways, Virgin America) with key columns including:
- `tweet_id`: Unique tweet identifier
- `airline_sentiment`: Ground-truth sentiment label (`positive`, `negative`, `neutral`)
- `airline_sentiment_confidence`: Annotator confidence score
- `negativereason`: Categorized complaint reason (e.g., Customer Service Issue, Late Flight, Cancelled Flight)
- `airline`: Target airline name
- `text`: Raw tweet body containing `@mentions`, URLs, emojis, hashtags, and slang
- `tweet_created`: Timestamp used for temporal trend analysis
- `retweet_count`, `user_timezone`, `tweet_location`: Engagement and metadata fields

---

## 3. Layer-by-Layer Component Breakdown

### Layer 1: Distributed Storage Layer — Hadoop HDFS (`hadoop/`)
- **Role**: Acts as the single source of truth for raw, staged, cleaned, and predicted datasets.
- **Deployment Mode**: Single-node **pseudo-distributed HDFS** running real `NameNode`, `DataNode`, and `SecondaryNameNode` daemons on `hdfs://localhost:9000` (inside WSL2 Ubuntu).
- **Planned HDFS Directory Layout**:
  ```text
  /airline_sentiment/
  ├── raw/            # Original Tweets.csv uploaded via `hdfs dfs -put`
  ├── staging/        # Schema-validated Parquet with corrupt-record handling
  ├── processed/      # Cleaned text, tokens, & normalized timestamps (Parquet)
  ├── models/         # Saved Spark MLlib PipelineModel artifacts
  ├── predictions/    # Test-set & full-dataset predictions + confidence scores
  └── analytics/      # Aggregated airline, topic/n-gram, & trend tables
  ```

### Layer 2: Ingestion & Validation (`src/ingestion/`)
- **Role**: Reads `Tweets.csv` directly from HDFS via `spark.read.csv("hdfs://localhost:9000/...")` using an explicit `StructType` schema and `PERMISSIVE` / corrupt-record tracking.
- **Why it matters**: Prevents silent type coercion errors (such as multiline tweet text breaking CSV rows—`multiLine=True`, `escape='"'` is essential for `Tweets.csv`).
- **Output**: Writes validated Parquet back to HDFS (`/airline_sentiment/staging/`).

### Layer 3: Distributed Preprocessing & NLP (`src/preprocessing/`)
- **Role**: Cleans noisy social media text using PySpark SQL functions (`regexp_replace`, `lower`, `trim`) and Spark MLlib transformers (`RegexTokenizer`, `StopWordsRemover`).
- **Cleaning Steps**:
  - Strip URLs (`http://`, `https://`), `@airline` mentions, HTML entities (`&amp;`), and non-alphabetic noise while preserving sentiment cues where helpful.
  - Handle missing `negativereason` / `tweet_location` values explicitly.
  - Parse `tweet_created` into standardized Spark `TimestampType` and date/hour partitions.

### Layer 4: AI-Assisted Sentiment Modeling (`src/modeling/`)
- **Role**: Combines classical scalable **Spark MLlib** models with **AI-assisted NLP** so the system demonstrates both distributed ML engineering and modern AI sentiment capabilities:
  1. **Spark MLlib Distributed Pipeline**:
     - `Tokenizer` -> `StopWordsRemover` -> `NGram` / `HashingTF` (or `CountVectorizer`) -> `IDF` -> `StringIndexer`
     - Train and compare multiple genuine classifiers: **Logistic Regression**, **Naive Bayes**, and **LinearSVC** on a stratified train/test split.
     - Evaluate using `MulticlassClassificationEvaluator` (Accuracy, Weighted Precision, Weighted Recall, Weighted F1) and real confusion matrices.
  2. **AI-Assisted NLP Signal / Comparison**:
     - Integrate **VADER** lexicon polarity scores and/or a pre-trained **HuggingFace Transformer** (`cardiffnlp/twitter-roberta-base-sentiment-latest` or `distilbert-base-uncased-finetuned-sst-2-english`) executed on Spark partitions (via `mapPartitions` / Pandas UDF) or evaluated side-by-side against Spark MLlib predictions to quantify where contextual AI outperforms bag-of-words TF-IDF (e.g., sarcasm, negation).
- **Rule Check**: All metrics are computed strictly on real held-out test data—zero synthetic or mocked accuracy numbers.

### Layer 5: Distributed Analytics & Topic/Trend Extraction (`src/analytics/`)
- **Role**: Runs Spark SQL and DataFrame aggregations over HDFS data to answer the core project objectives:
  1. **Overall Sentiment Distribution**: Counts and percentages of Positive, Negative, and Neutral tweets.
  2. **Airline-Wise Sentiment Breakdown**: Per-airline sentiment counts, positive/negative ratios, and confidence averages.
  3. **Negative Reason & Root-Cause Analysis**: Top complaint categories (`negativereason`) overall and per airline.
  4. **Frequently Discussed Topics**: Distributed unigram/bigram frequency & TF-IDF keyword extraction per sentiment class and per airline.
  5. **Temporal Sentiment Trends**: Hourly and daily tweet volume and sentiment shifts across the dataset's timeline.
- **Output**: Small aggregated summary tables exported from HDFS to `data/processed/` for fast dashboard rendering.

### Layer 6: Interactive Visualization Layer (`src/visualization/`)
- **Role**: Uses **Python Plotly** (`plotly.express` and `plotly.graph_objects`) to generate clean, interactive HTML charts and a unified HTML dashboard in `outputs/`:
  - Sentiment Distribution Donut/Bar Chart
  - Airline-Wise Stacked & Normalized Sentiment Chart
  - Top Complaint Reasons Heatmap / Horizontal Bar Chart
  - Frequent Topics & Bigram Bar Charts by Sentiment
  - Time-Series Sentiment Trend Line Chart
  - Model Evaluation Comparison & Confusion Matrix Heatmap

---

## 4. Shared Utilities & Configuration (`src/utils/`, `config/`)

- `SparkSession` builder configured cleanly with:
  - `spark.hadoop.fs.defaultFS` pointing to HDFS (`hdfs://localhost:9000`) when running against HDFS.
  - Configurable `local[*]` Spark master for pseudo-distributed development and unit testing.
  - Structured Python logging saved to `logs/`.

---

## 5. Testing Strategy (`tests/`)

Every module is tested before proceeding to the next phase:
- **Unit Tests (`tests/unit/`)**: Validate text-cleaning functions, schema definitions, config loading, and aggregation logic using small in-memory PySpark DataFrames.
- **Integration Tests (`tests/integration/`)**: Verify live HDFS connectivity (`hdfs dfs -ls`), Parquet read/write round-trips, MLlib pipeline training/inference, and Plotly HTML output generation.
