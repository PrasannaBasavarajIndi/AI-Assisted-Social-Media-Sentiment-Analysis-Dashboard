# 5–8 Minute Video Demonstration Script
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

- **Target Duration**: **6 minutes 45 seconds** (within the 5–8 minute college requirement)
- **Format**: Screen recording (Google Antigravity + WSL2 Ubuntu Terminal + Browser for HDFS Web UI `localhost:9870` & Streamlit Dashboard `localhost:8501`) with live narration by all 5 team members.

---

### Pre-Recording Setup (Before Pressing Record)
1. Open WSL2 Ubuntu terminal and run:
   ```bash
   cd ~/airline_sentiment_analysis
   bash hadoop/scripts/start_hdfs.sh
   hdfs dfsadmin -safemode wait
   ```
2. Open browser tabs ready at:
   - Tab 1: `http://localhost:9870` (Hadoop HDFS NameNode Web UI)
   - Tab 2: `http://localhost:8501` (after launching `streamlit run dashboard/app.py`)
3. Have Google Antigravity open showing the `airline_sentiment_analysis/` folder tree.

---

### Script Timeline

#### Segment 1: Introduction & Team Details (`0:00 – 0:45` | **Member 1**)
- **On Screen**: Title slide or `README.md` in Google Antigravity.
- **Narration**:
  > "Hello everyone. We are a team of five presenting our Big Data Engineering project: **AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark**. Today we will walk through our genuine end-to-end architecture—from raw tweet storage in **Hadoop HDFS**, distributed cleaning and analytics in **PySpark**, transparent **AI-assisted optimization**, to our interactive **Plotly and Streamlit dashboard**."
  *(Briefly introduce all 5 team members and each member's role.)*

#### Segment 2: Project Objective & Dataset Explanation (`0:45 – 1:35` | **Member 2**)
- **On Screen**: Terminal showing `python src/ingestion/inspect_dataset.py` output (`data/raw/Tweets.csv`).
- **Narration**:
  > "Our objective is to analyze customer opinions toward six major US airlines—United, US Airways, American, Southwest, Delta, and Virgin America—using the **Twitter US Airline Sentiment** dataset (`Tweets.csv`). As shown by our read-only inspection script, the raw file is **3.42 MB** with **14,640 rows** and **15 columns**, containing multiline tweet text, `airline_sentiment` labels (`negative`, `neutral`, `positive`), `negativereason` categories, and `tweet_created` timestamps, along with 36 exact duplicate rows and 155 duplicate `tweet_id`s."

#### Segment 3: Genuine Hadoop HDFS Demonstration (`1:35 – 2:45` | **Member 1**)
- **On Screen**: WSL2 terminal running `jps`, `hdfs dfs -ls /social_media_sentiment`, `hdfs dfs -head /social_media_sentiment/raw/Tweets.csv`, and Browser Tab 1 (`http://localhost:9870`).
- **Commands to show live**:
  ```bash
  jps
  hdfs dfs -ls -h /social_media_sentiment/raw /social_media_sentiment/processed /social_media_sentiment/output
  hdfs dfs -head /social_media_sentiment/raw/Tweets.csv
  ```
- **Narration**:
  > "Instead of faking HDFS with local folders, we run genuine **Apache Hadoop 3.3.6** inside WSL2 Ubuntu with OpenJDK 11. Here `jps` confirms live `NameNode`, `DataNode`, and `SecondaryNameNode` daemons, and the HDFS NameNode Web UI on port 9870 confirms 1 healthy DataNode. We created `/social_media_sentiment/raw`, `processed`, and `output`, uploaded `Tweets.csv`, verified exact byte size (`3,421,431` bytes), read samples directly from HDFS, and validated retrieved files via SHA-256 checksums."

#### Segment 4: PySpark Processing & Analytics Demonstration (`2:45 – 4:05` | **Member 2 & Member 4**)
- **On Screen**: `src/preprocessing/tweet_cleaner.py`, `src/analytics/sentiment_analyzer.py`, and terminal running:
  ```bash
  ~/venv_airline/bin/python scripts/run_phase3_pipeline.py
  ```
- **Narration**:
  > "Next, **Apache Spark 3.5.3** connects directly to `hdfs://localhost:9000/social_media_sentiment/raw/Tweets.csv` using an explicit `StructType` schema and `multiLine=True` so multiline tweets don't split rows. Our cleaning pipeline handles missing values, deduplicates `14,640` records down to `14,485` unique tweets, strips URLs and `@mentions` while preserving `original_text`, extracts dates, and tokenizes/removes stopwords. We then run five Spark SQL analytical operations—sentiment distribution, airline comparison, top keywords, negative complaint reasons, and daily trends—saving Parquet files back to HDFS and verifying zero nulls plus an exact cross-check against pandas."

#### Segment 5: AI-Assisted Coding & Optimization Demonstration (`4:05 – 5:00` | **Member 3**)
- **On Screen**: `AI_Assistance_Documentation.md` and `data/processed/phase4_benchmark_baseline.json` vs `phase4_benchmark_optimized.json`.
- **Narration**:
  > "Using Google Antigravity, we audited our PySpark pipeline for repeated scans and shuffle joins. First, we cached intermediate deduplicated DataFrames in `tweet_cleaner.py` so `Tweets.csv` isn't re-read from HDFS five times. Second, we replaced double-scan self-joins in `sentiment_analyzer.py` with single-pass `Window` aggregations and eliminated all `WindowExec` warnings. Our benchmark confirms total runtime dropped from **36.281s to 28.493s**—a **21.5% speedup**—while all seven SHA-256 output hashes stayed **100% identical**."

#### Segment 6: Interactive Dashboard Demonstration (`5:00 – 6:10` | **Member 5**)
- **On Screen**: Browser Tab 2 (`http://localhost:8501`) running `streamlit run dashboard/app.py`.
- **Live actions on screen**:
  1. Show the 5 KPI cards (`14,485` total, `2,333` positive, `9,084` negative, `3,068` neutral, `16.11%` positive).
  2. Scroll through all 6 Plotly charts (Donut, Grouped Airline Bar, Stacked Airline Bar with `100% Share` toggle, Top Words, Daily Trend, Negative Complaint Reasons) hovering to show interactive tooltips.
  3. Filter by **US Airways** vs **Virgin America** and narrow the **Date Range** to `2015-02-22 – 2015-02-24` to show KPIs, all charts, and dynamic insights updating live.
- **Narration**:
  > "Our Streamlit and Plotly dashboard reads directly from PySpark's exported summaries. Watching the filters update live, we immediately see how US Airways has 77.69% negative sentiment while Virgin America reaches 30.16% positive, and how February 22–23 saw a major spike in negative tweets."

#### Segment 7: Key Findings & Conclusion (`6:10 – 6:45` | **Member 5 / All**)
- **On Screen**: `docs/FINAL_PROJECT_REPORT.md` or dashboard insights panel.
- **Narration**:
  > "In summary, **62.71%** of analyzed airline tweets are negative, driven primarily by **Customer Service Issues (31.73%)** and **Late Flights (18.20%)**, with `flight`, `cancelled`, `service`, `hours`, and `hold` dominating negative vocabulary. By combining genuine Hadoop HDFS storage, Apache Spark processing, verified AI-assisted optimization, and interactive Plotly dashboards, we delivered a reproducible, tested Big Data analytics system. Thank you!"
