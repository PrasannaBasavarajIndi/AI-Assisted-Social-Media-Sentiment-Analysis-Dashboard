"""PySpark analytical operations for ground-truth sentiment analysis (Phase 3 & 4 optimized).

Uses single-pass aggregations with Spark ``Window`` functions over already-grouped
summary rows instead of performing separate full-dataset ``count()`` scans or
self-joins.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def compute_sentiment_distribution(cleaned_df: DataFrame) -> DataFrame:
    """Analysis 1: Overall Positive, Negative, and Neutral counts and percentages."""
    grouped = (
        cleaned_df
        .groupBy("sentiment_category")
        .agg(F.count("*").alias("tweet_count"))
        .cache()
    )
    total_count = int(grouped.agg(F.sum("tweet_count")).collect()[0][0] or 0)
    return (
        grouped
        .withColumn(
            "percentage",
            F.round((F.col("tweet_count") / F.lit(total_count)) * 100.0, 2)
            if total_count > 0
            else F.lit(0.0),
        )
        .orderBy(F.col("tweet_count").desc())
    )


def compute_airline_sentiment(cleaned_df: DataFrame) -> DataFrame:
    """Analysis 2: Airline-wise sentiment breakdown, total tweets, and percentages."""
    airline_window = Window.partitionBy("airline")
    return (
        cleaned_df
        .groupBy("airline", "sentiment_category")
        .agg(
            F.count("*").alias("tweet_count"),
            F.round(F.avg("airline_sentiment_confidence"), 4).alias("avg_confidence"),
        )
        .withColumn("airline_total", F.sum("tweet_count").over(airline_window))
        .withColumn(
            "percentage_of_airline",
            F.round((F.col("tweet_count") / F.col("airline_total")) * 100.0, 2),
        )
        .orderBy(F.col("airline_total").desc(), F.col("airline").asc(), F.col("tweet_count").desc())
    )


def compute_word_frequencies(cleaned_df: DataFrame, top_n: int = 50) -> DataFrame:
    """Analysis 3: Most frequently discussed words across tweets and by sentiment."""
    return (
        cleaned_df
        .select("sentiment_category", F.explode("filtered_tokens").alias("word"))
        .filter(F.length(F.col("word")) >= 2)
        .groupBy("word", "sentiment_category")
        .agg(F.count("*").alias("frequency"))
        .orderBy(F.col("frequency").desc(), F.col("word").asc())
        .limit(top_n)
    )


def compute_overall_top_words(cleaned_df: DataFrame, top_n: int = 30) -> DataFrame:
    """Aggregate overall top keywords regardless of sentiment."""
    return (
        cleaned_df
        .select(F.explode("filtered_tokens").alias("word"))
        .filter(F.length(F.col("word")) >= 2)
        .groupBy("word")
        .agg(F.count("*").alias("frequency"))
        .orderBy(F.col("frequency").desc(), F.col("word").asc())
        .limit(top_n)
    )


def compute_negative_reasons(cleaned_df: DataFrame) -> DataFrame:
    """Analysis 4: Negative sentiment root-cause / common complaint breakdown."""
    grouped = (
        cleaned_df
        .filter(F.col("sentiment_category") == "Negative")
        .groupBy("negativereason")
        .agg(
            F.count("*").alias("complaint_count"),
            F.round(F.avg("negativereason_confidence"), 4).alias("avg_reason_confidence"),
        )
        .cache()
    )
    neg_total = int(grouped.agg(F.sum("complaint_count")).collect()[0][0] or 0)
    return (
        grouped
        .withColumn(
            "percentage_of_negative",
            F.round((F.col("complaint_count") / F.lit(neg_total)) * 100.0, 2)
            if neg_total > 0
            else F.lit(0.0),
        )
        .orderBy(F.col("complaint_count").desc())
    )


def compute_negative_reasons_by_airline(cleaned_df: DataFrame) -> DataFrame:
    """Negative complaint counts broken down by airline and reason."""
    return (
        cleaned_df
        .filter(F.col("sentiment_category") == "Negative")
        .groupBy("airline", "negativereason")
        .agg(F.count("*").alias("complaint_count"))
        .orderBy(F.col("airline").asc(), F.col("complaint_count").desc())
    )


def compute_sentiment_trends_over_time(cleaned_df: DataFrame) -> DataFrame:
    """Analysis 5: Daily sentiment volume and percentage trends over tweet_date."""
    date_window = Window.partitionBy("tweet_date")
    return (
        cleaned_df
        .filter(F.col("tweet_date").isNotNull())
        .groupBy("tweet_date", "sentiment_category")
        .agg(F.count("*").alias("tweet_count"))
        .withColumn("daily_total", F.sum("tweet_count").over(date_window))
        .withColumn(
            "daily_percentage",
            F.round((F.col("tweet_count") / F.col("daily_total")) * 100.0, 2),
        )
        .orderBy(F.col("tweet_date").asc(), F.col("sentiment_category").asc())
    )


def compute_airline_daily_sentiment(cleaned_df: DataFrame) -> DataFrame:
    """Detailed daily x airline x sentiment counts for interactive dashboard filtering."""
    return (
        cleaned_df
        .filter(F.col("tweet_date").isNotNull())
        .groupBy("tweet_date", "airline", "sentiment_category")
        .agg(
            F.count("*").alias("tweet_count"),
            F.round(F.avg("airline_sentiment_confidence"), 4).alias("avg_confidence"),
        )
        .orderBy(F.col("tweet_date").asc(), F.col("airline").asc(), F.col("sentiment_category").asc())
    )


def compute_word_frequency_detailed(cleaned_df: DataFrame) -> DataFrame:
    """Detailed daily x airline x sentiment x word frequencies for filtered word charts."""
    return (
        cleaned_df
        .filter(F.col("tweet_date").isNotNull())
        .select("tweet_date", "airline", "sentiment_category", F.explode("filtered_tokens").alias("word"))
        .filter(F.length(F.col("word")) >= 2)
        .groupBy("tweet_date", "airline", "sentiment_category", "word")
        .agg(F.count("*").alias("frequency"))
        .orderBy(F.col("frequency").desc(), F.col("word").asc())
    )
