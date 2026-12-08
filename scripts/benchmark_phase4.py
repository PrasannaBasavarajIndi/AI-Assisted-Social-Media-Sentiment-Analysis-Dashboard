"""Benchmark and correctness-comparison harness for Phase 4 PySpark optimizations.

Runs the full HDFS -> Cleaning -> 5 Analytical Operations -> Save -> Validation
pipeline, measures actual wall-clock timings per stage with ``time.perf_counter()``,
and snapshots analytical outputs so BEFORE and AFTER results can be compared
mathematically.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys
import time
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics.sentiment_analyzer import (
    compute_airline_sentiment,
    compute_negative_reasons,
    compute_negative_reasons_by_airline,
    compute_overall_top_words,
    compute_sentiment_distribution,
    compute_sentiment_trends_over_time,
    compute_word_frequencies,
)
from src.analytics.validator import run_all_validations
from src.ingestion.hdfs_reader import read_tweets_csv
from src.preprocessing.tweet_cleaner import clean_tweets_pipeline
from src.utils.config_loader import build_hdfs_uri, load_config, resolve_project_path
from src.utils.spark_session import create_spark_from_config


def df_canonical_hash(df, sort_cols: list[str]) -> str:
    """Compute a deterministic SHA-256 hash of a Spark DataFrame's sorted rows."""
    pdf = df.toPandas()
    for col in pdf.columns:
        pdf[col] = pdf[col].astype(str)
    pdf = pdf.sort_values(by=sort_cols).reset_index(drop=True)
    payload = pdf.to_csv(index=False).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def run_benchmark(label: str) -> dict[str, Any]:
    config = load_config()
    hdfs_cfg = config["hdfs"]
    local_cfg = config["local"]

    default_fs = hdfs_cfg["default_fs"]
    raw_uri = build_hdfs_uri(default_fs, hdfs_cfg["raw_csv_path"])
    processed_base = build_hdfs_uri(default_fs, hdfs_cfg["processed_dir"])
    output_base = build_hdfs_uri(default_fs, hdfs_cfg["output_dir"])
    local_processed_dir = resolve_project_path(local_cfg["processed_dir"])
    local_processed_dir.mkdir(parents=True, exist_ok=True)

    spark = create_spark_from_config(config, use_hdfs=True)
    timings: dict[str, float] = {}
    t_total_start = time.perf_counter()

    try:
        t0 = time.perf_counter()
        raw_df = read_tweets_csv(spark, raw_uri)
        timings["read_setup_sec"] = round(time.perf_counter() - t0, 3)

        t1 = time.perf_counter()
        cleaned_df, stats = clean_tweets_pipeline(raw_df)
        timings["cleaning_and_cache_sec"] = round(time.perf_counter() - t1, 3)

        t2 = time.perf_counter()
        sentiment_summary_df = compute_sentiment_distribution(cleaned_df).cache()
        airline_sentiment_df = compute_airline_sentiment(cleaned_df).cache()
        word_freq_by_sentiment_df = compute_word_frequencies(cleaned_df, top_n=60).cache()
        overall_top_words_df = compute_overall_top_words(cleaned_df, top_n=30).cache()
        negative_reasons_df = compute_negative_reasons(cleaned_df).cache()
        negative_reasons_airline_df = compute_negative_reasons_by_airline(cleaned_df).cache()
        sentiment_trends_df = compute_sentiment_trends_over_time(cleaned_df).cache()

        # Materialize hashes of every analytical table
        output_hashes = {
            "sentiment_summary": df_canonical_hash(sentiment_summary_df, ["sentiment_category"]),
            "airline_sentiment": df_canonical_hash(airline_sentiment_df, ["airline", "sentiment_category"]),
            "word_frequency_by_sentiment": df_canonical_hash(
                word_freq_by_sentiment_df, ["word", "sentiment_category"]
            ),
            "word_frequency_overall": df_canonical_hash(overall_top_words_df, ["word"]),
            "negative_reasons": df_canonical_hash(negative_reasons_df, ["negativereason"]),
            "negative_reasons_by_airline": df_canonical_hash(
                negative_reasons_airline_df, ["airline", "negativereason"]
            ),
            "sentiment_trends": df_canonical_hash(
                sentiment_trends_df, ["tweet_date", "sentiment_category"]
            ),
        }
        timings["analytics_sec"] = round(time.perf_counter() - t2, 3)

        t3 = time.perf_counter()
        cleaned_df.write.mode("overwrite").parquet(f"{processed_base}/cleaned_tweets.parquet")
        sentiment_summary_df.write.mode("overwrite").parquet(f"{output_base}/sentiment_summary.parquet")
        airline_sentiment_df.write.mode("overwrite").parquet(f"{output_base}/airline_sentiment.parquet")
        word_freq_by_sentiment_df.write.mode("overwrite").parquet(
            f"{output_base}/word_frequency_by_sentiment.parquet"
        )
        overall_top_words_df.write.mode("overwrite").parquet(f"{output_base}/word_frequency_overall.parquet")
        negative_reasons_df.write.mode("overwrite").parquet(f"{output_base}/negative_reasons.parquet")
        negative_reasons_airline_df.write.mode("overwrite").parquet(
            f"{output_base}/negative_reasons_by_airline.parquet"
        )
        sentiment_trends_df.write.mode("overwrite").parquet(f"{output_base}/sentiment_trends.parquet")
        timings["hdfs_save_sec"] = round(time.perf_counter() - t3, 3)

        t4 = time.perf_counter()
        validation_report = run_all_validations(
            stats=stats,
            cleaned_df=cleaned_df,
            sentiment_df=sentiment_summary_df,
            airline_df=airline_sentiment_df,
            neg_reason_df=negative_reasons_df,
            sample_airline="Virgin America",
        )
        timings["validation_sec"] = round(time.perf_counter() - t4, 3)
        timings["total_sec"] = round(time.perf_counter() - t_total_start, 3)

        result = {
            "mode": label,
            "timings_sec": timings,
            "cleaning_stats": validation_report["cleaning_stats"],
            "all_validations_passed": validation_report["all_validations_passed"],
            "output_hashes": output_hashes,
        }
        out_file = local_processed_dir / f"phase4_benchmark_{label}.json"
        out_file.write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(json.dumps(result, indent=2))
        return result
    finally:
        spark.stop()


def compare_baseline_and_optimized(local_processed_dir: Path) -> None:
    """Assert canonical hash equivalence between baseline and optimized runs."""
    base_file = local_processed_dir / "phase4_benchmark_baseline.json"
    opt_file = local_processed_dir / "phase4_benchmark_optimized.json"
    baseline = json.loads(base_file.read_text(encoding="utf-8"))
    optimized = json.loads(opt_file.read_text(encoding="utf-8"))

    for key, base_hash in baseline["output_hashes"].items():
        opt_hash = optimized["output_hashes"].get(key)
        if base_hash != opt_hash:
            raise AssertionError(f"Output mismatch for {key}: {base_hash} != {opt_hash}")

    print("HASH_EQUIVALENCE_VERIFIED=True (all 7 analytical output hashes identical)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Phase 3/4 pipeline.")
    parser.add_argument("--label", required=True, choices=["baseline", "optimized"])
    parser.add_argument("--compare", action="store_true", help="Verify hash match with baseline.")
    args = parser.parse_args()
    run_benchmark(args.label)
    if args.compare:
        config = load_config()
        compare_baseline_and_optimized(resolve_project_path(config["local"]["processed_dir"]))


if __name__ == "__main__":
    main()
