# Team Contribution Document (5 Members)
## AI-Assisted Social Media Sentiment Analysis Using Hadoop and Apache Spark

---

## 1. Team Roster & Assigned Responsibilities

| Member | Name / Roll No. *(Fill Before Submission)* | Role Title | Primary Modules & Files Owned | Graded Criteria Supported |
| :--- | :--- | :--- | :--- | :--- |
| **Member 1** | `[Member 1 Name / Roll No.]` | **Big Data Infrastructure & HDFS Lead** | WSL2 Ubuntu setup, OpenJDK 11 + Hadoop 3.3.6 install, `hadoop/conf/` (`core-site.xml`, `hdfs-site.xml`), `hadoop/scripts/` (`setup_hdfs_user.sh`, `start_hdfs.sh`, `stop_hdfs.sh`, `hdfs_operations.sh`) | **HDFS (5 marks)** + Video Segments 1 & 3 |
| **Member 2** | `[Member 2 Name / Roll No.]` | **PySpark ETL & Preprocessing Lead** | `config/config.yaml`, `src/utils/` (`config_loader.py`, `spark_session.py`), `src/ingestion/` (`inspect_dataset.py`, `hdfs_reader.py`), `src/preprocessing/tweet_cleaner.py`, `tests/unit/test_inspect_dataset.py` | **PySpark (8 marks — ETL)** + Video Segments 2 & 4 |
| **Member 3** | `[Member 3 Name / Roll No.]` | **AI Assistance & Spark Optimization Lead** | Performance & error-handling audit, `scripts/benchmark_phase4.py`, `AI_Assistance_Documentation.md`, `docs/AI_ASSISTANCE_LOG.md`, baseline vs. optimized SHA-256 verification | **AI Assistance (5 marks)** + Video Segment 5 |
| **Member 4** | `[Member 4 Name / Roll No.]` | **Spark Analytics & Validation Lead** | `src/analytics/sentiment_analyzer.py`, `src/analytics/validator.py`, `scripts/run_phase3_pipeline.py`, `scripts/export_dashboard_data.py`, `tests/unit/test_phase3_spark.py`, `tests/integration/test_e2e_pipeline.py` | **PySpark (8 marks — Analytics)** + Video Segment 4 |
| **Member 5** | `[Member 5 Name / Roll No.]` | **Dashboard, Testing & Documentation Lead** | `src/visualization/dashboard_charts.py`, `dashboard/app.py`, `tests/unit/test_dashboard.py`, `docs/FINAL_PROJECT_REPORT.md`, `docs/REFLECTION.md`, `docs/VIDEO_PRESENTATION_SCRIPT.md`, `PROJECT_EVALUATION_TRACKER.md` | **Dashboard (7 marks)** & **Report/Reflection/Video (5 marks)** + Video Segments 6 & 7 |

---

## 2. Collaborative Verification Responsibilities (All 5 Members)

- **Code & Test Reviews**: Every member verified modules via `pytest tests/ -v` and `scripts/run_full_e2e_test.sh`.
- **Evidence Collection**:
  - Member 1 captures HDFS screenshots (`docs/evidence/hdfs/`).
  - Members 2 & 4 capture PySpark execution & validation screenshots (`docs/evidence/pyspark/`).
  - Member 5 captures Streamlit/Plotly dashboard screenshots (`docs/evidence/dashboard/`) and coordinates final video recording (`docs/video/`).
  - Member 3 appends any team ChatGPT prompts/responses into `AI_Assistance_Documentation.md`.

---

## 3. Team Member Sign-Off

| Member | Signature / Initials | Date |
| :--- | :--- | :--- |
| Member 1 | _____________________ | ____________ |
| Member 2 | _____________________ | ____________ |
| Member 3 | _____________________ | ____________ |
| Member 4 | _____________________ | ____________ |
| Member 5 | _____________________ | ____________ |
