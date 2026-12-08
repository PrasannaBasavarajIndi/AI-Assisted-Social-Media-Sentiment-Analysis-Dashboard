"""Phase 3 End-to-End PySpark Pipeline Runner (HDFS -> Cleaning -> Analytics -> HDFS & Validation).

Note: Phase 3 strictly performs ground-truth sentiment analysis and PySpark
analytical aggregations; no ML prediction model is trained here (reserved for Phase 4).
"""

from __future__ import annotations

import json
from pathlib import Path
import sys

# Ensure project root is importable when executed as a standalone script
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics.sentiment_analyzer import (
    compute_airline_daily_sentiment,
    compute_airline_sentiment,
    compute_negative_reasons,
    compute_negative_reasons_by_airline,
    compute_overall_top_words,
    compute_sentiment_distribution,
    compute_sentiment_trends_over_time,
    compute_word_frequencies,
    compute_word_frequency_detailed,
)
from src.analytics.validator import run_all_validations
from src.ingestion.hdfs_reader import read_tweets_csv
from src.preprocessing.tweet_cleaner import clean_tweets_pipeline
from src.utils.config_loader import build_hdfs_uri, load_config, resolve_project_path
from src.utils.spark_session import create_spark_from_config


def save_spark_and_local_csv(df, hdfs_uri: str, local_csv_path: Path) -> None:
    """Save a Spark DataFrame to HDFS (Parquet) and export a clean local CSV summary.

    Caches small aggregated DataFrames briefly so the HDFS Parquet write and local
    CSV export reuse the same computed partitions rather than re-running aggregations.
    """
    cached_df = df.cache()
    try:
        cached_df.write.mode("overwrite").parquet(hdfs_uri)
        local_csv_path.parent.mkdir(parents=True, exist_ok=True)
        cached_df.toPandas().to_csv(local_csv_path, index=False)
    finally:
        cached_df.unpersist()


def main() -> None:
    config = load_config()
    hdfs_cfg = config["hdfs"]
    local_cfg = config["local"]

    default_fs = hdfs_cfg["default_fs"]
    raw_uri = build_hdfs_uri(default_fs, hdfs_cfg["raw_csv_path"])
    processed_base = build_hdfs_uri(default_fs, hdfs_cfg["processed_dir"])
    output_base = build_hdfs_uri(default_fs, hdfs_cfg["output_dir"])
    local_processed_dir = resolve_project_path(local_cfg["processed_dir"])

    print("=" * 72)
    print("PHASE 3: APACHE SPARK & PYSPARK DATA PROCESSING (CONNECTED TO HDFS)")
    print("=" * 72)

    spark = create_spark_from_config(config, use_hdfs=True)
    try:
        print(f"SparkSession active | version={spark.version} | defaultFS={default_fs}")
        print(f"\n--- Task 1: Reading Tweets.csv directly from HDFS: {raw_uri} ---")
        raw_df = read_tweets_csv(spark, raw_uri)
        raw_df.printSchema()
        print("Sample raw records (first 5 rows):")
        raw_df.select("tweet_id", "airline", "airline_sentiment", "tweet_created", "text").show(
            5, truncate=65
        )

        print("\n--- Task 2: Running PySpark Data Cleaning & NLP Preprocessing ---")
        cleaned_df, stats = clean_tweets_pipeline(raw_df)

        print(
            f"Record counts: raw={stats.raw_count} -> exact_dedup={stats.after_exact_dedup_count} "
            f"-> id_dedup={stats.after_id_dedup_count} -> non_empty={stats.after_empty_filter_count} "
            f"-> final_cleaned={stats.final_cleaned_count}"
        )
        print("Sample cleaned records (original text preserved alongside cleaned_text & tokens):")
        cleaned_df.select(
            "tweet_id", "airline", "sentiment_category", "tweet_date", "original_text", "cleaned_text", "filtered_tokens"
        ).show(5, truncate=45)

        print("\n--- Tasks 3 & 4: Running Ground-Truth Sentiment & 5 Analytical Operations ---")
        sentiment_summary_df = compute_sentiment_distribution(cleaned_df)
        airline_sentiment_df = compute_airline_sentiment(cleaned_df)
        word_freq_by_sentiment_df = compute_word_frequencies(cleaned_df, top_n=60)
        overall_top_words_df = compute_overall_top_words(cleaned_df, top_n=30)
        negative_reasons_df = compute_negative_reasons(cleaned_df)
        negative_reasons_airline_df = compute_negative_reasons_by_airline(cleaned_df)
        sentiment_trends_df = compute_sentiment_trends_over_time(cleaned_df)

        print("\n[Analysis 1] Overall Sentiment Distribution:")
        sentiment_summary_df.show(truncate=False)

        print("[Analysis 2] Airline-Wise Sentiment Comparison:")
        airline_sentiment_df.show(30, truncate=False)

        print("[Analysis 3a] Top Overall Frequently Used Words:")
        overall_top_words_df.show(20, truncate=False)

        print("[Analysis 3b] Top Words by Sentiment:")
        word_freq_by_sentiment_df.show(20, truncate=False)

        print("[Analysis 4] Negative Sentiment & Common Complaints:")
        negative_reasons_df.show(truncate=False)

        print("[Analysis 5] Sentiment Trends Over Time (Daily):")
        sentiment_trends_df.show(30, truncate=False)

        print("\n--- Task 5: Saving Cleaned Dataset & Analytical Results to HDFS ---")
        cleaned_hdfs_uri = f"{processed_base}/cleaned_tweets.parquet"
        cleaned_df.write.mode("overwrite").parquet(cleaned_hdfs_uri)
        print(f"Saved cleaned dataset (Parquet) -> {cleaned_hdfs_uri}")

        save_spark_and_local_csv(
            sentiment_summary_df,
            f"{output_base}/sentiment_summary.parquet",
            local_processed_dir / "sentiment_summary.csv",
        )
        save_spark_and_local_csv(
            airline_sentiment_df,
            f"{output_base}/airline_sentiment.parquet",
            local_processed_dir / "airline_sentiment.csv",
        )
        save_spark_and_local_csv(
            word_freq_by_sentiment_df,
            f"{output_base}/word_frequency_by_sentiment.parquet",
            local_processed_dir / "word_frequency_by_sentiment.csv",
        )
        save_spark_and_local_csv(
            overall_top_words_df,
            f"{output_base}/word_frequency_overall.parquet",
            local_processed_dir / "word_frequency_overall.csv",
        )
        save_spark_and_local_csv(
            negative_reasons_df,
            f"{output_base}/negative_reasons.parquet",
            local_processed_dir / "negative_reasons.csv",
        )
        save_spark_and_local_csv(
            negative_reasons_airline_df,
            f"{output_base}/negative_reasons_by_airline.parquet",
            local_processed_dir / "negative_reasons_by_airline.csv",
        )
        save_spark_and_local_csv(
            sentiment_trends_df,
            f"{output_base}/sentiment_trends.parquet",
            local_processed_dir / "sentiment_trends.csv",
        )
        airline_daily_df = compute_airline_daily_sentiment(cleaned_df)
        save_spark_and_local_csv(
            airline_daily_df,
            f"{output_base}/airline_daily_sentiment.parquet",
            local_processed_dir / "airline_daily_sentiment.csv",
        )
        words_detailed_df = compute_word_frequency_detailed(cleaned_df).cache()
        try:
            words_detailed_df.write.mode("overwrite").parquet(
                f"{output_base}/word_frequency_detailed.parquet"
            )
            words_detailed_df.toPandas().to_parquet(
                local_processed_dir / "word_frequency_detailed.parquet", index=False
            )
        finally:
            words_detailed_df.unpersist()
        print(f"Saved all analytical Parquet outputs to {output_base} and CSV summaries to {local_processed_dir}")

        print("\n--- Task 6: Validation Checks ---")
        validation_report = run_all_validations(
            stats=stats,
            cleaned_df=cleaned_df,
            sentiment_df=sentiment_summary_df,
            airline_df=airline_sentiment_df,
            neg_reason_df=negative_reasons_df,
            sample_airline="Virgin America",
        )
        print(json.dumps(validation_report, indent=2))

        report_path = local_processed_dir / "phase3_validation_report.json"
        report_path.write_text(json.dumps(validation_report, indent=2), encoding="utf-8")

        if not validation_report["all_validations_passed"]:
            raise RuntimeError("One or more Phase 3 validation checks failed!")

        print("\nSUCCESS: Phase 3 PySpark pipeline and all validations passed!")
    finally:
        if "cleaned_df" in locals():
            cleaned_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
