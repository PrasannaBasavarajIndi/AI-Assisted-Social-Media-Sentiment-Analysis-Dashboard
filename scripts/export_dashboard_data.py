"""Export PySpark dashboard datasets directly from HDFS cleaned Parquet."""

from __future__ import annotations

from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics.sentiment_analyzer import (
    compute_airline_daily_sentiment,
    compute_word_frequency_detailed,
)
from src.utils.config_loader import build_hdfs_uri, load_config, resolve_project_path
from src.utils.spark_session import create_spark_from_config


def main() -> None:
    config = load_config()
    hdfs_cfg = config["hdfs"]
    local_cfg = config["local"]

    default_fs = hdfs_cfg["default_fs"]
    cleaned_uri = f"{build_hdfs_uri(default_fs, hdfs_cfg['processed_dir'])}/cleaned_tweets.parquet"
    output_base = build_hdfs_uri(default_fs, hdfs_cfg["output_dir"])
    local_processed_dir = resolve_project_path(local_cfg["processed_dir"])
    local_processed_dir.mkdir(parents=True, exist_ok=True)

    spark = create_spark_from_config(config, use_hdfs=True)
    try:
        cleaned_df = spark.read.parquet(cleaned_uri).cache()

        daily_airline_df = compute_airline_daily_sentiment(cleaned_df).cache()
        daily_airline_df.write.mode("overwrite").parquet(f"{output_base}/airline_daily_sentiment.parquet")
        daily_airline_pdf = daily_airline_df.toPandas()
        daily_airline_pdf.to_csv(local_processed_dir / "airline_daily_sentiment.csv", index=False)
        print(f"Exported airline_daily_sentiment.csv: {len(daily_airline_pdf)} rows")

        words_detailed_df = compute_word_frequency_detailed(cleaned_df).cache()
        words_detailed_df.write.mode("overwrite").parquet(f"{output_base}/word_frequency_detailed.parquet")
        words_detailed_pdf = words_detailed_df.toPandas()
        words_detailed_pdf.to_parquet(local_processed_dir / "word_frequency_detailed.parquet", index=False)
        print(f"Exported word_frequency_detailed.parquet: {len(words_detailed_pdf)} rows")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
