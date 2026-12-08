"""Validation checks for cleaned data and Spark analytical outputs (Task 6)."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.preprocessing.tweet_cleaner import CleaningStats


REQUIRED_CLEAN_COLUMNS = (
    "tweet_id",
    "airline",
    "sentiment_category",
    "original_text",
    "cleaned_text",
    "negativereason",
    "tweet_date",
    "tweet_time",
    "filtered_tokens",
)


def check_missing_values(cleaned_df: DataFrame) -> dict[str, int]:
    """Count nulls in every required column after cleaning."""
    agg_exprs = [
        F.sum(F.when(F.col(col_name).isNull(), 1).otherwise(0)).alias(col_name)
        for col_name in REQUIRED_CLEAN_COLUMNS
    ]
    row = cleaned_df.agg(*agg_exprs).collect()[0]
    return {col_name: int(row[col_name] or 0) for col_name in REQUIRED_CLEAN_COLUMNS}


def check_percentage_sums(
    sentiment_df: DataFrame,
    airline_df: DataFrame,
    neg_reason_df: DataFrame,
    tolerance: float = 0.1,
) -> dict[str, Any]:
    """Verify that sentiment, airline-wise, and negative-reason percentages sum to ~100%."""
    overall_sum = float(
        sentiment_df.agg(F.sum("percentage")).collect()[0][0] or 0.0
    )
    neg_reason_sum = float(
        neg_reason_df.agg(F.sum("percentage_of_negative")).collect()[0][0] or 0.0
    )

    airline_sums_rows = (
        airline_df
        .groupBy("airline")
        .agg(F.round(F.sum("percentage_of_airline"), 2).alias("pct_sum"))
        .collect()
    )
    airline_sums = {row["airline"]: float(row["pct_sum"]) for row in airline_sums_rows}

    all_airlines_valid = all(abs(val - 100.0) <= tolerance for val in airline_sums.values())
    overall_valid = abs(overall_sum - 100.0) <= tolerance
    neg_reason_valid = abs(neg_reason_sum - 100.0) <= tolerance

    return {
        "overall_percentage_sum": round(overall_sum, 2),
        "overall_valid": overall_valid,
        "negative_reason_percentage_sum": round(neg_reason_sum, 2),
        "negative_reason_valid": neg_reason_valid,
        "airline_percentage_sums": airline_sums,
        "all_airlines_valid": all_airlines_valid,
    }


def validate_against_sample_pandas(cleaned_df: DataFrame, target_airline: str = "Virgin America") -> dict[str, Any]:
    """Independently cross-check Spark aggregations against pandas on a subset."""
    subset_spark = cleaned_df.filter(F.col("airline") == target_airline)
    spark_counts_rows = (
        subset_spark
        .groupBy("sentiment_category")
        .agg(F.count("*").alias("cnt"))
        .collect()
    )
    spark_counts = {row["sentiment_category"]: int(row["cnt"]) for row in spark_counts_rows}

    pdf = subset_spark.select("tweet_id", "airline", "sentiment_category").toPandas()
    pandas_counts = {
        str(k): int(v)
        for k, v in pdf["sentiment_category"].value_counts().items()
    }

    matches = spark_counts == pandas_counts
    return {
        "sample_airline": target_airline,
        "sample_row_count": int(len(pdf)),
        "spark_counts": spark_counts,
        "pandas_counts": pandas_counts,
        "exact_match": matches,
    }


def run_all_validations(
    stats: CleaningStats,
    cleaned_df: DataFrame,
    sentiment_df: DataFrame,
    airline_df: DataFrame,
    neg_reason_df: DataFrame,
    sample_airline: str = "Virgin America",
) -> dict[str, Any]:
    """Execute all Task 6 validation checks and return a structured report."""
    null_counts = check_missing_values(cleaned_df)
    pct_checks = check_percentage_sums(sentiment_df, airline_df, neg_reason_df)
    sample_check = validate_against_sample_pandas(cleaned_df, target_airline=sample_airline)

    zero_nulls_ok = all(cnt == 0 for cnt in null_counts.values())
    counts_consistent = (
        stats.raw_count >= stats.after_exact_dedup_count >= stats.after_id_dedup_count
        >= stats.after_empty_filter_count >= stats.final_cleaned_count > 0
    )
    sentiment_total = int(sentiment_df.agg(F.sum("tweet_count")).collect()[0][0] or 0)
    total_matches_cleaned = sentiment_total == stats.final_cleaned_count

    passed = (
        zero_nulls_ok
        and counts_consistent
        and total_matches_cleaned
        and pct_checks["overall_valid"]
        and pct_checks["negative_reason_valid"]
        and pct_checks["all_airlines_valid"]
        and sample_check["exact_match"]
    )

    return {
        "cleaning_stats": {
            "raw_count": stats.raw_count,
            "after_exact_dedup_count": stats.after_exact_dedup_count,
            "after_id_dedup_count": stats.after_id_dedup_count,
            "after_empty_filter_count": stats.after_empty_filter_count,
            "final_cleaned_count": stats.final_cleaned_count,
        },
        "sentiment_summary_total": sentiment_total,
        "total_matches_cleaned": total_matches_cleaned,
        "missing_values_after_cleaning": null_counts,
        "zero_nulls_in_required_columns": zero_nulls_ok,
        "percentage_checks": pct_checks,
        "independent_sample_check": sample_check,
        "all_validations_passed": passed,
    }
