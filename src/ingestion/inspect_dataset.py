"""Dataset inspection utility for the Twitter US Airline Sentiment dataset.

Reads ``Tweets.csv`` in read-only mode (without modifying the source file)
and reports file size, dimensions, column data types, sentiment label counts,
tweet text column statistics, missing values, and duplicate records.
"""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

import pandas as pd


DEFAULT_DATASET_PATH = Path(__file__).resolve().parents[2] / "data" / "raw" / "Tweets.csv"


def inspect_dataset(csv_path: Path) -> dict[str, Any]:
    """Inspect a CSV dataset without modifying the original file.

    Args:
        csv_path: Path to the local ``Tweets.csv`` file.

    Returns:
        Dictionary containing file metadata, schema types, sentiment
        distribution, tweet text summary, missing values, and duplicate counts.

    Raises:
        FileNotFoundError: If ``csv_path`` does not exist.
    """
    if not csv_path.exists():
        raise FileNotFoundError(f"Dataset not found at: {csv_path}")

    file_size_bytes = csv_path.stat().st_size
    df = pd.read_csv(csv_path)

    missing_counts = {col: int(count) for col, count in df.isna().sum().items()}
    missing_pct = {
        col: round((int(count) / len(df)) * 100, 2) if len(df) > 0 else 0.0
        for col, count in df.isna().sum().items()
    }

    sentiment_col = "airline_sentiment" if "airline_sentiment" in df.columns else None
    text_col = "text" if "text" in df.columns else None

    sentiment_counts: dict[str, int] = {}
    if sentiment_col:
        sentiment_counts = {
            str(label): int(cnt)
            for label, cnt in df[sentiment_col].value_counts(dropna=False).items()
        }

    airline_counts: dict[str, int] = {}
    if "airline" in df.columns:
        airline_counts = {
            str(airline): int(cnt)
            for airline, cnt in df["airline"].value_counts(dropna=False).items()
        }

    text_stats: dict[str, Any] = {}
    if text_col:
        lengths = df[text_col].dropna().astype(str).str.len()
        text_stats = {
            "column": text_col,
            "non_null_count": int(df[text_col].notna().sum()),
            "min_char_length": int(lengths.min()) if len(lengths) else 0,
            "max_char_length": int(lengths.max()) if len(lengths) else 0,
            "avg_char_length": round(float(lengths.mean()), 2) if len(lengths) else 0.0,
            "duplicate_texts": int(df[text_col].duplicated().sum()),
        }

    tweet_id_duplicates = (
        int(df["tweet_id"].duplicated().sum()) if "tweet_id" in df.columns else None
    )

    return {
        "file_path": str(csv_path),
        "file_size_bytes": file_size_bytes,
        "file_size_mb": round(file_size_bytes / (1024 * 1024), 4),
        "row_count": int(len(df)),
        "column_count": int(len(df.columns)),
        "columns_and_dtypes": {col: str(dtype) for col, dtype in df.dtypes.items()},
        "sentiment_label_column": sentiment_col,
        "sentiment_distribution": sentiment_counts,
        "airline_distribution": airline_counts,
        "text_column_summary": text_stats,
        "missing_values": missing_counts,
        "missing_percentages": missing_pct,
        "exact_duplicate_rows": int(df.duplicated().sum()),
        "duplicate_tweet_ids": tweet_id_duplicates,
    }


def format_report(summary: dict[str, Any]) -> str:
    """Format the dataset inspection dictionary as a readable report."""
    lines = [
        "=" * 70,
        "TWITTER US AIRLINE SENTIMENT - DATASET INSPECTION REPORT",
        "=" * 70,
        f"File Path       : {summary['file_path']}",
        f"File Size       : {summary['file_size_bytes']:,} bytes ({summary['file_size_mb']} MB)",
        f"Dimensions      : {summary['row_count']:,} rows x {summary['column_count']} columns",
        "",
        "--- Columns & Inferred Pandas Data Types ---",
    ]
    for col, dtype in summary["columns_and_dtypes"].items():
        miss = summary["missing_values"][col]
        pct = summary["missing_percentages"][col]
        lines.append(f"  - {col:<30} | {dtype:<10} | missing: {miss:>6,} ({pct:>5.2f}%)")

    lines.extend([
        "",
        f"--- Sentiment Labels ({summary['sentiment_label_column']}) ---",
    ])
    for label, cnt in summary["sentiment_distribution"].items():
        pct = (cnt / summary["row_count"]) * 100 if summary["row_count"] else 0.0
        lines.append(f"  - {label:<12}: {cnt:>6,} ({pct:>5.2f}%)")

    lines.extend(["", "--- Airlines Covered ---"])
    for airline, cnt in summary["airline_distribution"].items():
        lines.append(f"  - {airline:<18}: {cnt:>6,}")

    text_stats = summary["text_column_summary"]
    if text_stats:
        lines.extend([
            "",
            f"--- Tweet Text Column ({text_stats['column']}) ---",
            f"  - Non-null tweets   : {text_stats['non_null_count']:,}",
            f"  - Char length range : {text_stats['min_char_length']} to {text_stats['max_char_length']} chars",
            f"  - Avg char length   : {text_stats['avg_char_length']} chars",
            f"  - Duplicate texts   : {text_stats['duplicate_texts']:,}",
        ])

    lines.extend([
        "",
        "--- Duplicate Check ---",
        f"  - Exact duplicate rows : {summary['exact_duplicate_rows']:,}",
        f"  - Duplicate tweet_ids  : {summary['duplicate_tweet_ids']:,}",
        "=" * 70,
    ])
    return "\n".join(lines)


def main() -> None:
    """CLI entry point for dataset inspection."""
    parser = argparse.ArgumentParser(description="Inspect Tweets.csv without modifying it.")
    parser.add_argument(
        "--path",
        type=Path,
        default=DEFAULT_DATASET_PATH,
        help="Path to Tweets.csv (defaults to data/raw/Tweets.csv).",
    )
    args = parser.parse_args()
    summary = inspect_dataset(args.path)
    print(format_report(summary))


if __name__ == "__main__":
    main()
