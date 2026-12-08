"""Unit & functional tests for Phase 5 Plotly & Streamlit dashboard logic."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import plotly.graph_objects as go
import pytest

from src.visualization.dashboard_charts import (
    build_airline_comparison_bar_chart,
    build_airline_stacked_bar_chart,
    build_negative_reasons_chart,
    build_sentiment_donut_chart,
    build_sentiment_trend_chart,
    build_word_frequency_chart,
    compute_kpis,
    filter_dashboard_data,
    generate_dynamic_insights,
    load_dashboard_data,
)


PROCESSED_DIR = Path(__file__).resolve().parents[2] / "data" / "processed"


def test_load_dashboard_data_missing_directory_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Processed data directory not found"):
        load_dashboard_data(tmp_path / "nonexistent")


def test_load_dashboard_data_missing_files_raises(tmp_path: Path) -> None:
    empty_dir = tmp_path / "processed"
    empty_dir.mkdir()
    with pytest.raises(FileNotFoundError, match="Missing PySpark output files"):
        load_dashboard_data(empty_dir)


def test_kpis_filters_charts_and_insights_on_real_pyspark_outputs() -> None:
    data = load_dashboard_data(PROCESSED_DIR)

    # 1. Full dataset check (matches Phase 3 validated 14,485 cleaned tweets)
    all_airlines = sorted(data.daily_airline_df["airline"].unique().tolist())
    all_sentiments = ["Negative", "Neutral", "Positive"]
    min_date = data.daily_airline_df["tweet_date"].min()
    max_date = data.daily_airline_df["tweet_date"].max()

    full_filtered = filter_dashboard_data(data, all_airlines, all_sentiments, min_date, max_date)
    full_kpis = compute_kpis(full_filtered.daily_airline_df)

    assert full_kpis["total_tweets"] == 14485
    assert full_kpis["negative_tweets"] == 9084
    assert full_kpis["neutral_tweets"] == 3068
    assert full_kpis["positive_tweets"] == 2333
    assert full_kpis["positive_pct"] == 16.11

    # 2. Verify all 6 Plotly charts render valid figures with data
    figs = [
        build_sentiment_donut_chart(full_filtered.daily_airline_df),
        build_airline_comparison_bar_chart(full_filtered.daily_airline_df),
        build_airline_stacked_bar_chart(full_filtered.daily_airline_df, normalize_pct=False),
        build_airline_stacked_bar_chart(full_filtered.daily_airline_df, normalize_pct=True),
        build_word_frequency_chart(full_filtered.words_detailed_df, top_n=20),
        build_sentiment_trend_chart(full_filtered.daily_airline_df),
        build_negative_reasons_chart(full_filtered.negative_reasons_airline_df),
    ]
    for fig in figs:
        assert isinstance(fig, go.Figure)
        assert len(fig.data) >= 1

    full_insights = generate_dynamic_insights(
        full_filtered.daily_airline_df,
        full_filtered.words_detailed_df,
        full_filtered.negative_reasons_airline_df,
    )
    assert any("US Airways" in line for line in full_insights)
    assert any("Virgin America" in line for line in full_insights)
    assert any("Customer Service Issue" in line for line in full_insights)

    # 3. Test airline + sentiment + date range filtering combined
    sub_filtered = filter_dashboard_data(
        data,
        airlines=["Delta", "Virgin America"],
        sentiments=["Positive", "Negative"],
        start_date=date(2015, 2, 20),
        end_date=date(2015, 2, 23),
    )
    sub_kpis = compute_kpis(sub_filtered.daily_airline_df)
    assert 0 < sub_kpis["total_tweets"] < full_kpis["total_tweets"]
    assert sub_kpis["neutral_tweets"] == 0

    sub_donut = build_sentiment_donut_chart(sub_filtered.daily_airline_df)
    sub_words = build_word_frequency_chart(sub_filtered.words_detailed_df, top_n=10)
    sub_trend = build_sentiment_trend_chart(sub_filtered.daily_airline_df)
    assert len(sub_donut.data) >= 1
    assert len(sub_words.data) >= 1
    assert len(sub_trend.data) == 2  # Positive and Negative traces only

    # 4. Test non-Negative filter empties negative complaint reasons gracefully
    pos_only = filter_dashboard_data(data, ["Delta"], ["Positive"], min_date, max_date)
    assert pos_only.negative_reasons_airline_df.empty
    pos_insights = generate_dynamic_insights(
        pos_only.daily_airline_df,
        pos_only.words_detailed_df,
        pos_only.negative_reasons_airline_df,
    )
    assert any("Delta" in line for line in pos_insights)


def test_streamlit_apptest_renders_kpis_and_interactive_filters() -> None:
    from streamlit.testing.v1 import AppTest

    app_path = Path(__file__).resolve().parents[2] / "dashboard" / "app.py"
    at = AppTest.from_file(str(app_path), default_timeout=20).run()
    assert not at.exception

    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Total Tweets Analysed"] == "14,485"
    assert metrics["Positive Tweets"] == "2,333"
    assert metrics["Negative Tweets"] == "9,084"
    assert metrics["Neutral Tweets"] == "3,068"
    assert metrics["Positive Sentiment %"] == "16.11%"

    # Filter down to Virgin America and toggle 100% stacked mode
    at.sidebar.multiselect[0].set_value(["Virgin America"]).run()
    at.sidebar.checkbox[0].check().run()
    assert not at.exception
    filtered_metrics = {m.label: m.value for m in at.metric}
    assert filtered_metrics["Total Tweets Analysed"] == "504"
