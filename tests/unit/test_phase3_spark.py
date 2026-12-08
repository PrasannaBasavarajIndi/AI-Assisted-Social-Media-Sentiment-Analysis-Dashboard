"""Unit tests for Phase 3 PySpark cleaning, analytics, and validation modules."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from src.analytics.sentiment_analyzer import (
    compute_airline_sentiment,
    compute_negative_reasons,
    compute_overall_top_words,
    compute_sentiment_distribution,
    compute_sentiment_trends_over_time,
)
from src.analytics.validator import run_all_validations
from src.ingestion.hdfs_reader import get_tweets_schema, read_tweets_csv
from src.preprocessing.tweet_cleaner import clean_tweets_pipeline


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .appName("Phase3UnitTests")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_cleaning_and_analytics_pipeline(spark: SparkSession) -> None:
    rows = [
        (101, "positive", 1.0, None, None, "Delta", None, "u1", None, 0, "@Delta Great flight! https://t.co/xyz", None, "2015-02-24 10:00:00 -0800", None, None),
        (101, "positive", 0.9, None, None, "Delta", None, "u1", None, 0, "@Delta Great flight! https://t.co/xyz", None, "2015-02-24 10:00:00 -0800", None, None),
        (102, "negative", 1.0, "Late Flight", 0.8, "Delta", None, "u2", None, 1, "@Delta Flight delayed again &amp; bags missing!", None, "2015-02-24 11:00:00 -0800", "NYC", "Eastern"),
        (103, "neutral", 0.7, None, None, "United", None, "u3", None, 0, "@United Checking flight status", None, "2015-02-25 09:00:00 -0800", None, None),
        (104, "negative", 0.9, "Cancelled Flight", 0.9, "United", None, "u4", None, 2, "   ", None, "2015-02-25 10:00:00 -0800", None, None),
    ]
    raw_df = spark.createDataFrame(rows, schema=get_tweets_schema())

    cleaned_df, stats = clean_tweets_pipeline(raw_df)

    # 5 raw -> 4 unique tweet_ids -> 3 non-empty tweets
    assert stats.raw_count == 5
    assert stats.after_id_dedup_count == 4
    assert stats.final_cleaned_count == 3

    collected = {r["tweet_id"]: r for r in cleaned_df.collect()}
    assert collected[101]["original_text"] == "@Delta Great flight! https://t.co/xyz"
    assert collected[101]["cleaned_text"] == "great flight"
    assert collected[101]["sentiment_category"] == "Positive"
    assert collected[101]["airline_sentiment_confidence"] == 1.0
    assert "great" in collected[101]["filtered_tokens"]
    assert "flight" in collected[101]["filtered_tokens"]

    sentiment_df = compute_sentiment_distribution(cleaned_df)
    airline_df = compute_airline_sentiment(cleaned_df)
    words_df = compute_overall_top_words(cleaned_df, top_n=10)
    neg_df = compute_negative_reasons(cleaned_df)
    trends_df = compute_sentiment_trends_over_time(cleaned_df)

    assert sentiment_df.count() == 3
    assert airline_df.count() == 3
    assert words_df.filter(words_df["word"] == "flight").collect()[0]["frequency"] >= 2
    assert neg_df.collect()[0]["negativereason"] == "Late Flight"
    assert trends_df.count() >= 2

    validation = run_all_validations(
        stats=stats,
        cleaned_df=cleaned_df,
        sentiment_df=sentiment_df,
        airline_df=airline_df,
        neg_reason_df=neg_df,
        sample_airline="Delta",
    )
    assert validation["all_validations_passed"] is True


def test_read_tweets_csv_error_handling(spark: SparkSession, tmp_path) -> None:
    with pytest.raises(ValueError, match="non-empty"):
        read_tweets_csv(spark, "   ")

    with pytest.raises(FileNotFoundError, match="Unable to read Tweets.csv"):
        read_tweets_csv(spark, str(tmp_path / "does_not_exist.csv"))

    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text("tweet_id,airline_sentiment,text\n", encoding="utf-8")
    with pytest.raises(ValueError, match="empty"):
        read_tweets_csv(spark, str(empty_csv))
