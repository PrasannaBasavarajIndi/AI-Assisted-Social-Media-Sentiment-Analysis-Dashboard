"""Unit tests for the dataset inspection utility."""

from pathlib import Path
import pytest

from src.ingestion.inspect_dataset import format_report, inspect_dataset


def test_inspect_dataset_reports_counts_and_does_not_modify_file(tmp_path: Path) -> None:
    sample_csv = tmp_path / "sample_tweets.csv"
    content = (
        "tweet_id,airline_sentiment,negativereason,airline,text\n"
        "1,positive,,Delta,@Delta great flight!\n"
        "2,negative,Late Flight,United,@United delayed again\n"
        "2,negative,Late Flight,United,@United delayed again\n"
    )
    sample_csv.write_text(content, encoding="utf-8")
    before_bytes = sample_csv.read_bytes()

    summary = inspect_dataset(sample_csv)

    assert sample_csv.read_bytes() == before_bytes
    assert summary["row_count"] == 3
    assert summary["column_count"] == 5
    assert summary["sentiment_distribution"] == {"negative": 2, "positive": 1}
    assert summary["missing_values"]["negativereason"] == 1
    assert summary["exact_duplicate_rows"] == 1
    assert summary["duplicate_tweet_ids"] == 1
    assert "DATASET INSPECTION REPORT" in format_report(summary)


def test_inspect_dataset_raises_on_missing_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        inspect_dataset(tmp_path / "missing.csv")
