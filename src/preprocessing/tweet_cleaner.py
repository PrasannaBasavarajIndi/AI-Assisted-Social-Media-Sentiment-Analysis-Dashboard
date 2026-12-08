"""PySpark data cleaning and NLP preprocessing module for Tweets.csv."""

from __future__ import annotations

from dataclasses import dataclass

from pyspark import StorageLevel
from pyspark.ml.feature import RegexTokenizer, StopWordsRemover
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


VALID_SENTIMENTS = ("Positive", "Negative", "Neutral")


@dataclass
class CleaningStats:
    """Record counts captured at each cleaning stage for validation."""

    raw_count: int
    after_exact_dedup_count: int
    after_id_dedup_count: int
    after_empty_filter_count: int
    final_cleaned_count: int


def handle_missing_values(df: DataFrame) -> DataFrame:
    """Replace missing values in optional metadata and numeric fields cleanly."""
    return (
        df
        .withColumn(
            "airline_sentiment_confidence",
            F.coalesce(F.col("airline_sentiment_confidence"), F.lit(0.0)),
        )
        .withColumn(
            "negativereason_confidence",
            F.coalesce(F.col("negativereason_confidence"), F.lit(0.0)),
        )
        .withColumn(
            "retweet_count",
            F.coalesce(F.col("retweet_count"), F.lit(0)),
        )
        .withColumn(
            "negativereason",
            F.when(
                F.col("negativereason").isNull() | (F.trim(F.col("negativereason")) == ""),
                F.lit("None"),
            ).otherwise(F.trim(F.col("negativereason"))),
        )
        .withColumn(
            "airline",
            F.when(
                F.col("airline").isNull() | (F.trim(F.col("airline")) == ""),
                F.lit("Unknown"),
            ).otherwise(F.trim(F.col("airline"))),
        )
        .withColumn(
            "tweet_location",
            F.when(
                F.col("tweet_location").isNull() | (F.trim(F.col("tweet_location")) == ""),
                F.lit("Unknown"),
            ).otherwise(F.trim(F.col("tweet_location"))),
        )
        .withColumn(
            "user_timezone",
            F.when(
                F.col("user_timezone").isNull() | (F.trim(F.col("user_timezone")) == ""),
                F.lit("Unknown"),
            ).otherwise(F.trim(F.col("user_timezone"))),
        )
    )


def remove_duplicates(df: DataFrame) -> tuple[DataFrame, int, int]:
    """Remove exact duplicate rows and duplicate tweet_ids deterministically.

    Caches intermediate deduplicated DataFrames briefly so ``count()`` calls
    do not re-read raw CSV data from HDFS or repeat shuffles downstream.
    """
    exact_dedup = df.dropDuplicates().persist(StorageLevel.MEMORY_AND_DISK)
    after_exact_count = exact_dedup.count()

    window_spec = Window.partitionBy("tweet_id").orderBy(
        F.col("airline_sentiment_confidence").desc_nulls_last()
    )
    id_dedup = (
        exact_dedup
        .withColumn("_row_num", F.row_number().over(window_spec))
        .filter(F.col("tweet_id").isNull() | (F.col("_row_num") == 1))
        .drop("_row_num")
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    after_id_count = id_dedup.count()
    exact_dedup.unpersist()
    return id_dedup, after_exact_count, after_id_count


def remove_empty_tweets(df: DataFrame) -> DataFrame:
    """Filter out records where the raw tweet text is null or whitespace-only."""
    return df.filter(F.col("text").isNotNull() & (F.length(F.trim(F.col("text"))) > 0))


def normalize_text_and_fields(df: DataFrame) -> DataFrame:
    """Normalize text, standardize sentiment categories, and extract date/time fields.

    Preserves the original tweet text in ``text`` (and ``original_text``)
    while storing normalized lowercase text in ``cleaned_text``.
    """
    cleaned = F.col("text")
    # Decode common Twitter HTML entities before stripping punctuation
    cleaned = F.regexp_replace(cleaned, r"&amp;", " and ")
    cleaned = F.regexp_replace(cleaned, r"&lt;|&gt;|&quot;", " ")
    # Strip URLs and @mentions
    cleaned = F.regexp_replace(cleaned, r"https?://\S+|www\.\S+", " ")
    cleaned = F.regexp_replace(cleaned, r"@[A-Za-z0-9_]+", " ")
    cleaned = F.lower(cleaned)
    # Remove punctuation, digits, and special symbols for clean token extraction
    cleaned = F.regexp_replace(cleaned, r"[^a-z\s]", " ")
    cleaned = F.trim(F.regexp_replace(cleaned, r"\s+", " "))

    sentiment_norm = F.lower(F.trim(F.col("airline_sentiment")))
    sentiment_category = (
        F.when(sentiment_norm == "positive", F.lit("Positive"))
        .when(sentiment_norm == "negative", F.lit("Negative"))
        .when(sentiment_norm == "neutral", F.lit("Neutral"))
        .otherwise(F.lit("Unknown"))
    )

    parsed_ts = F.to_timestamp(F.col("tweet_created"), "yyyy-MM-dd HH:mm:ss Z")

    return (
        df
        .withColumn("original_text", F.col("text"))
        .withColumn("cleaned_text", cleaned)
        .withColumn("sentiment_category", sentiment_category)
        .filter(F.col("sentiment_category").isin(list(VALID_SENTIMENTS)))
        .withColumn("tweet_timestamp", parsed_ts)
        .withColumn("tweet_date", F.to_date(F.col("tweet_timestamp")))
        .withColumn("tweet_time", F.date_format(F.col("tweet_timestamp"), "HH:mm:ss"))
        .withColumn("tweet_hour", F.hour(F.col("tweet_timestamp")))
    )


def tokenize_and_remove_stopwords(df: DataFrame) -> DataFrame:
    """Tokenize cleaned text and remove English + Twitter noise stopwords."""
    tokenizer = RegexTokenizer(
        inputCol="cleaned_text",
        outputCol="tokens",
        pattern=r"\s+",
        minTokenLength=2,
    )
    tokenized_df = tokenizer.transform(df)

    default_stopwords = StopWordsRemover.loadDefaultStopWords("english")
    custom_stopwords = list(set(default_stopwords) | {"amp", "rt", "im", "dont", "cant", "ive"})

    remover = StopWordsRemover(
        inputCol="tokens",
        outputCol="filtered_tokens",
        stopWords=custom_stopwords,
    )
    return remover.transform(tokenized_df)


def clean_tweets_pipeline(raw_df: DataFrame) -> tuple[DataFrame, CleaningStats]:
    """Execute the complete Task 2 PySpark cleaning and transformation pipeline.

    Uses targeted caching (``MEMORY_AND_DISK``) and ``unpersist()`` so raw CSV
    data is read from HDFS once and intermediate shuffles are not recomputed.
    """
    cached_raw = raw_df.persist(StorageLevel.MEMORY_AND_DISK)
    raw_count = cached_raw.count()

    df_no_nulls = handle_missing_values(cached_raw)
    df_dedup, after_exact_count, after_id_count = remove_duplicates(df_no_nulls)
    cached_raw.unpersist()

    df_non_empty = remove_empty_tweets(df_dedup)
    df_normalized = normalize_text_and_fields(df_non_empty)
    df_final = tokenize_and_remove_stopwords(df_normalized).persist(StorageLevel.MEMORY_AND_DISK)

    # Materialize df_final once; empty-tweet filter count is computed from df_non_empty
    # only if needed, avoiding an extra uncached scan before tokenization.
    after_empty_count = df_non_empty.count()
    final_count = df_final.count()
    df_dedup.unpersist()

    stats = CleaningStats(
        raw_count=raw_count,
        after_exact_dedup_count=after_exact_count,
        after_id_dedup_count=after_id_count,
        after_empty_filter_count=after_empty_count,
        final_cleaned_count=final_count,
    )
    return df_final, stats
