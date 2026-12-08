# Final Deliverables & College Evaluation Mapping Checklist

---

## 1. Organized Final Project Deliverables

| Deliverable Category | Exact Location(s) Inside `airline_sentiment_analysis/` | Status |
| :--- | :--- | :--- |
| **1. Source Code** | `src/utils/` (`config_loader.py`, `spark_session.py`), `src/ingestion/` (`inspect_dataset.py`, `hdfs_reader.py`), `src/preprocessing/` (`tweet_cleaner.py`), `src/analytics/` (`sentiment_analyzer.py`, `validator.py`), `src/visualization/` (`dashboard_charts.py`), `scripts/` (`setup_spark_wsl.sh`, `run_phase3_pipeline.py`, `run_phase3_wsl.sh`, `benchmark_phase4.py`, `export_dashboard_data.py`, `run_full_e2e_test.sh`), `tests/` | Ready |
| **2. Dataset** | `data/raw/Tweets.csv` (`3,421,431` bytes, untouched original), `data/samples/Tweets_retrieved_from_hdfs.csv` (HDFS round-trip verified) | Ready |
| **3. Configuration Files** | `config/config.yaml`, `config/config.example.yaml`, `hadoop/conf/core-site.xml`, `hadoop/conf/hdfs-site.xml`, `hadoop/scripts/*.sh`, `requirements.txt`, `.gitignore` | Ready |
| **4. Processed Results** | HDFS `/social_media_sentiment/processed/cleaned_tweets.parquet` & `/social_media_sentiment/output/*.parquet`; local exports in `data/processed/*.csv`, `word_frequency_detailed.parquet`, `phase3_validation_report.json`, `phase4_benchmark_*.json` | Ready |
| **5. Dashboard** | `dashboard/app.py`, `src/visualization/dashboard_charts.py` | Ready |
| **6. AI Documentation** | `AI_Assistance_Documentation.md` (with ChatGPT log slot), `docs/AI_ASSISTANCE_LOG.md` | Ready *(add ChatGPT entries if used)* |
| **7. Project Report & Supporting Docs** | `docs/FINAL_PROJECT_REPORT.md` (20 sections), `docs/REFLECTION.md`, `docs/TEAM_CONTRIBUTION.md`, `docs/ARCHITECTURE.md`, `docs/INSTALLATION_CHECKLIST.md`, `PROJECT_REQUIREMENTS.md`, `PROJECT_EVALUATION_TRACKER.md` | Ready *(fill member names/roll nos.)* |
| **8. Screenshots** | `docs/evidence/hdfs/`, `docs/evidence/pyspark/`, `docs/evidence/dashboard/` | Pending user capture |
| **9. Video Presentation** | `docs/VIDEO_PRESENTATION_SCRIPT.md` + `docs/video/` (for final `.mp4` recording) | Script Ready; Recording Pending |
| **10. README & Execution Guide** | `README.md`, `docs/INSTALLATION_CHECKLIST.md` | Ready |

---

## 2. College Evaluation Criterion-to-Evidence Mapping (30 Marks)

| Criterion | Marks | Mandatory Requirements | Exact Implementation & Verification Evidence |
| :--- | :---: | :--- | :--- |
| **1. Hadoop HDFS** | **5** | Genuine Hadoop setup, directory creation, upload, listing, reading, retrieval + screenshots | `hadoop/conf/*.xml`, `hadoop/scripts/*.sh`, `logs/phase2_hdfs_operations.log` (SHA-256 match `ea94b23f...`, `3,421,431` bytes, HTTP 302 on `localhost:9870`), `tests/integration/test_e2e_pipeline.py` + user screenshots in `docs/evidence/hdfs/` |
| **2. PySpark** | **8** | Read from HDFS, clean & transform tweets, >=3 analytical operations + validation | `src/ingestion/hdfs_reader.py`, `src/preprocessing/tweet_cleaner.py`, `src/analytics/sentiment_analyzer.py` (5 analyses + detailed exports), `src/analytics/validator.py`, `logs/phase6_e2e_verification.log`, `data/processed/phase3_validation_report.json` |
| **3. AI Assistance** | **5** | Code generation, debugging, optimization with prompts, changes & verification | `AI_Assistance_Documentation.md` (4 detailed examples + benchmark `36.281s -> 28.493s` + `HASH_EQUIVALENCE_VERIFIED=True`), `scripts/benchmark_phase4.py`, `docs/AI_ASSISTANCE_LOG.md` |
| **4. Dashboard** | **7** | Interactive Plotly/Streamlit dashboard with >=3 visualizations & data-backed insights | `dashboard/app.py`, `src/visualization/dashboard_charts.py` (5 KPI cards, 6 Plotly charts, 3 sidebar filters, dynamic insights), `tests/unit/test_dashboard.py` (`AppTest` + live HTTP `200`) + user screenshots in `docs/evidence/dashboard/` |
| **5. Report, Reflection & Video** | **5** | Complete report, learning outcomes, challenges, AI contributions, insights & demo video | `docs/FINAL_PROJECT_REPORT.md`, `docs/REFLECTION.md`, `docs/TEAM_CONTRIBUTION.md`, `docs/VIDEO_PRESENTATION_SCRIPT.md` + user video recording in `docs/video/` |
