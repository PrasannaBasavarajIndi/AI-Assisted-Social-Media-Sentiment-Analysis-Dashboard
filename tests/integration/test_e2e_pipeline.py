"""Integration tests verifying live HDFS artifacts, Spark outputs, and Dashboard."""

from __future__ import annotations

from pathlib import Path
import subprocess

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[2]
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


def _hdfs_available() -> bool:
    """Return True only if Hadoop CLI and NameNode on localhost:9000 are reachable."""
    try:
        res = subprocess.run(
            ["hdfs", "dfs", "-ls", "/social_media_sentiment/raw/Tweets.csv"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        return res.returncode == 0
    except FileNotFoundError:
        return False


@pytest.mark.skipif(not _hdfs_available(), reason="Live HDFS cluster is not active in this shell.")
def test_hdfs_directories_and_pyspark_outputs_exist() -> None:
    expected_hdfs_paths = [
        "/social_media_sentiment/raw/Tweets.csv",
        "/social_media_sentiment/processed/cleaned_tweets.parquet",
        "/social_media_sentiment/output/sentiment_summary.parquet",
        "/social_media_sentiment/output/airline_sentiment.parquet",
        "/social_media_sentiment/output/airline_daily_sentiment.parquet",
        "/social_media_sentiment/output/word_frequency_detailed.parquet",
        "/social_media_sentiment/output/negative_reasons.parquet",
        "/social_media_sentiment/output/sentiment_trends.parquet",
    ]
    for path in expected_hdfs_paths:
        res = subprocess.run(
            ["hdfs", "dfs", "-test", "-e", path],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        assert res.returncode == 0, f"Missing HDFS artifact: {path}"


def test_local_spark_exports_and_validation_report_present() -> None:
    expected_local_files = [
        "sentiment_summary.csv",
        "airline_sentiment.csv",
        "airline_daily_sentiment.csv",
        "negative_reasons.csv",
        "negative_reasons_by_airline.csv",
        "word_frequency_overall.csv",
        "word_frequency_by_sentiment.csv",
        "word_frequency_detailed.parquet",
        "sentiment_trends.csv",
        "phase3_validation_report.json",
    ]
    for fname in expected_local_files:
        fpath = PROCESSED_DIR / fname
        assert fpath.exists() and fpath.stat().st_size > 0, f"Missing or empty: {fpath}"
