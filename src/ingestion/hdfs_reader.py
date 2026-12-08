"""PySpark HDFS ingestion module for reading raw Tweets.csv."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType
from pyspark.sql.utils import AnalysisException


def get_tweets_schema() -> StructType:
    """Return the explicit Spark StructType schema for Tweets.csv."""
    return StructType([
        StructField("tweet_id", LongType(), True),
        StructField("airline_sentiment", StringType(), True),
        StructField("airline_sentiment_confidence", DoubleType(), True),
        StructField("negativereason", StringType(), True),
        StructField("negativereason_confidence", DoubleType(), True),
        StructField("airline", StringType(), True),
        StructField("airline_sentiment_gold", StringType(), True),
        StructField("name", StringType(), True),
        StructField("negativereason_gold", StringType(), True),
        StructField("retweet_count", LongType(), True),
        StructField("text", StringType(), True),
        StructField("tweet_coord", StringType(), True),
        StructField("tweet_created", StringType(), True),
        StructField("tweet_location", StringType(), True),
        StructField("user_timezone", StringType(), True),
    ])


def read_tweets_csv(spark: SparkSession, source_uri: str) -> DataFrame:
    """Read Tweets.csv from HDFS (or local path) with explicit schema and error handling.

    ``Tweets.csv`` contains embedded newline characters inside quoted tweet text,
    so ``multiLine=True``, ``quote='"'``, and ``escape='"'`` are mandatory to
    prevent rows from splitting mid-tweet.

    Args:
        spark: Active SparkSession.
        source_uri: Full HDFS URI (e.g., ``hdfs://localhost:9000/social_media_sentiment/raw/Tweets.csv``)
            or local file path for unit testing.

    Returns:
        Raw PySpark DataFrame matching ``get_tweets_schema()``.

    Raises:
        ValueError: If ``source_uri`` is empty or the loaded dataset has zero rows.
        FileNotFoundError: If the HDFS or local source path does not exist.
    """
    if not source_uri or not source_uri.strip():
        raise ValueError("source_uri must be a non-empty HDFS URI or local file path.")

    try:
        df = (
            spark.read
            .option("header", "true")
            .option("multiLine", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("mode", "PERMISSIVE")
            .schema(get_tweets_schema())
            .csv(source_uri)
        )
        # Validate schema attachment and path existence early (head(1) avoids full scan)
        if not df.head(1):
            raise ValueError(f"Dataset at '{source_uri}' is empty (0 records found).")
        return df
    except AnalysisException as exc:
        raise FileNotFoundError(
            f"Unable to read Tweets.csv from '{source_uri}'. "
            "Ensure HDFS daemons are running (start_hdfs.sh) and the file exists in HDFS."
        ) from exc
