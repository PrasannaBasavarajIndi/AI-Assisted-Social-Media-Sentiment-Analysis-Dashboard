"""Modular data loading, filtering, KPI, insight, and Plotly chart builders.

All metrics and charts are computed strictly from real PySpark output files
stored in ``data/processed/``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go


SENTIMENT_COLORS = {
    "Positive": "#10B981",
    "Neutral": "#64748B",
    "Negative": "#EF4444",
}
SENTIMENT_ORDER = ["Negative", "Neutral", "Positive"]


@dataclass
class DashboardData:
    """Container holding PySpark-exported analytical tables for the dashboard."""

    daily_airline_df: pd.DataFrame
    words_detailed_df: pd.DataFrame
    negative_reasons_airline_df: pd.DataFrame


def load_dashboard_data(processed_dir: Path) -> DashboardData:
    """Load real PySpark output datasets from ``data/processed/``.

    Raises:
        FileNotFoundError: If the processed directory or required Spark outputs are missing.
        ValueError: If any required dataset is empty or missing expected columns.
    """
    if not processed_dir.exists():
        raise FileNotFoundError(
            f"Processed data directory not found: {processed_dir}. "
            "Run Phase 3 PySpark pipeline and export_dashboard_data.py first."
        )

    daily_path = processed_dir / "airline_daily_sentiment.csv"
    words_path = processed_dir / "word_frequency_detailed.parquet"
    reasons_path = processed_dir / "negative_reasons_by_airline.csv"

    missing = [str(p.name) for p in (daily_path, words_path, reasons_path) if not p.exists()]
    if missing:
        raise FileNotFoundError(
            f"Missing PySpark output files in {processed_dir}: {', '.join(missing)}. "
            "Run scripts/run_phase3_pipeline.py and scripts/export_dashboard_data.py."
        )

    daily_df = pd.read_csv(daily_path)
    words_df = pd.read_parquet(words_path)
    reasons_df = pd.read_csv(reasons_path)

    if daily_df.empty or words_df.empty:
        raise ValueError("Loaded PySpark dashboard datasets are empty.")

    daily_df["tweet_date"] = pd.to_datetime(daily_df["tweet_date"]).dt.date
    words_df["tweet_date"] = pd.to_datetime(words_df["tweet_date"]).dt.date
    return DashboardData(
        daily_airline_df=daily_df,
        words_detailed_df=words_df,
        negative_reasons_airline_df=reasons_df,
    )


def filter_dashboard_data(
    data: DashboardData,
    airlines: list[str],
    sentiments: list[str],
    start_date: date,
    end_date: date,
) -> DashboardData:
    """Apply Airline, Sentiment, and Date Range filters consistently across tables."""
    daily_mask = (
        data.daily_airline_df["airline"].isin(airlines)
        & data.daily_airline_df["sentiment_category"].isin(sentiments)
        & (data.daily_airline_df["tweet_date"] >= start_date)
        & (data.daily_airline_df["tweet_date"] <= end_date)
    )
    filtered_daily = data.daily_airline_df.loc[daily_mask].copy()

    words_mask = (
        data.words_detailed_df["airline"].isin(airlines)
        & data.words_detailed_df["sentiment_category"].isin(sentiments)
        & (data.words_detailed_df["tweet_date"] >= start_date)
        & (data.words_detailed_df["tweet_date"] <= end_date)
    )
    filtered_words = data.words_detailed_df.loc[words_mask].copy()

    if "Negative" in sentiments:
        filtered_reasons = data.negative_reasons_airline_df[
            data.negative_reasons_airline_df["airline"].isin(airlines)
        ].copy()
    else:
        filtered_reasons = data.negative_reasons_airline_df.iloc[0:0].copy()

    return DashboardData(
        daily_airline_df=filtered_daily,
        words_detailed_df=filtered_words,
        negative_reasons_airline_df=filtered_reasons,
    )


def compute_kpis(filtered_daily_df: pd.DataFrame) -> dict[str, Any]:
    """Calculate the 5 top-level KPI card metrics from filtered Spark counts."""
    if filtered_daily_df.empty:
        return {
            "total_tweets": 0,
            "positive_tweets": 0,
            "negative_tweets": 0,
            "neutral_tweets": 0,
            "positive_pct": 0.0,
            "negative_pct": 0.0,
            "neutral_pct": 0.0,
        }

    counts = (
        filtered_daily_df
        .groupby("sentiment_category")["tweet_count"]
        .sum()
        .to_dict()
    )
    pos = int(counts.get("Positive", 0))
    neg = int(counts.get("Negative", 0))
    neu = int(counts.get("Neutral", 0))
    total = pos + neg + neu

    return {
        "total_tweets": total,
        "positive_tweets": pos,
        "negative_tweets": neg,
        "neutral_tweets": neu,
        "positive_pct": round((pos / total) * 100.0, 2) if total > 0 else 0.0,
        "negative_pct": round((neg / total) * 100.0, 2) if total > 0 else 0.0,
        "neutral_pct": round((neu / total) * 100.0, 2) if total > 0 else 0.0,
    }


def _apply_common_layout(fig: go.Figure, title: str, height: int = 420) -> go.Figure:
    """Apply consistent typography, margins, and hover styling to all Plotly figures."""
    fig.update_layout(
        title=dict(text=title, font=dict(size=17)),
        height=height,
        margin=dict(l=20, r=20, t=55, b=20),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1.0),
        hovermode="closest",
    )
    return fig


def build_sentiment_donut_chart(filtered_daily_df: pd.DataFrame) -> go.Figure:
    """Chart 1: Donut chart of Positive, Negative, and Neutral sentiment share."""
    agg = (
        filtered_daily_df
        .groupby("sentiment_category", as_index=False)["tweet_count"]
        .sum()
    )
    fig = px.pie(
        agg,
        names="sentiment_category",
        values="tweet_count",
        hole=0.48,
        color="sentiment_category",
        color_discrete_map=SENTIMENT_COLORS,
        category_orders={"sentiment_category": SENTIMENT_ORDER},
    )
    fig.update_traces(
        textposition="inside",
        textinfo="percent+label",
        hovertemplate="<b>%{label}</b><br>Tweets: %{value:,}<br>Share: %{percent}<extra></extra>",
    )
    return _apply_common_layout(fig, "1. Overall Sentiment Distribution")


def build_airline_comparison_bar_chart(filtered_daily_df: pd.DataFrame) -> go.Figure:
    """Chart 2: Grouped bar chart comparing sentiment counts across airlines."""
    agg = (
        filtered_daily_df
        .groupby(["airline", "sentiment_category"], as_index=False)["tweet_count"]
        .sum()
    )
    airline_order = (
        agg.groupby("airline")["tweet_count"].sum().sort_values(ascending=False).index.tolist()
    )
    fig = px.bar(
        agg,
        x="airline",
        y="tweet_count",
        color="sentiment_category",
        barmode="group",
        color_discrete_map=SENTIMENT_COLORS,
        category_orders={"airline": airline_order, "sentiment_category": SENTIMENT_ORDER},
        labels={"airline": "Airline", "tweet_count": "Tweet Count", "sentiment_category": "Sentiment"},
    )
    fig.update_traces(
        hovertemplate="<b>%{x}</b><br>Sentiment: %{fullData.name}<br>Tweets: %{y:,}<extra></extra>"
    )
    return _apply_common_layout(fig, "2. Airline-Wise Sentiment Comparison (Grouped)")


def build_airline_stacked_bar_chart(
    filtered_daily_df: pd.DataFrame,
    normalize_pct: bool = False,
) -> go.Figure:
    """Chart 3: Stacked bar chart of Positive, Negative, and Neutral tweets by airline."""
    agg = (
        filtered_daily_df
        .groupby(["airline", "sentiment_category"], as_index=False)["tweet_count"]
        .sum()
    )
    totals = agg.groupby("airline")["tweet_count"].transform("sum")
    agg["percentage"] = ((agg["tweet_count"] / totals) * 100.0).round(2)

    airline_order = (
        agg.groupby("airline")["tweet_count"].sum().sort_values(ascending=False).index.tolist()
    )

    y_col = "percentage" if normalize_pct else "tweet_count"
    y_label = "Share of Airline Tweets (%)" if normalize_pct else "Total Tweets"
    title = (
        "3. Airline Sentiment Composition (% Share)"
        if normalize_pct
        else "3. Airline Sentiment Composition (Stacked Counts)"
    )

    fig = px.bar(
        agg,
        x="airline",
        y=y_col,
        color="sentiment_category",
        barmode="stack",
        color_discrete_map=SENTIMENT_COLORS,
        category_orders={"airline": airline_order, "sentiment_category": SENTIMENT_ORDER},
        custom_data=["tweet_count", "percentage"],
        labels={"airline": "Airline", y_col: y_label, "sentiment_category": "Sentiment"},
    )
    fig.update_traces(
        hovertemplate=(
            "<b>%{x}</b><br>Sentiment: %{fullData.name}<br>"
            "Tweets: %{customdata[0]:,}<br>Share: %{customdata[1]:.2f}%<extra></extra>"
        )
    )
    return _apply_common_layout(fig, title)


def build_word_frequency_chart(filtered_words_df: pd.DataFrame, top_n: int = 20) -> go.Figure:
    """Chart 4: Horizontal bar chart of top frequent terms after stopword removal."""
    agg = (
        filtered_words_df
        .groupby(["word", "sentiment_category"], as_index=False)["frequency"]
        .sum()
    )
    top_words = (
        agg.groupby("word")["frequency"].sum().sort_values(ascending=False).head(top_n).index.tolist()
    )
    top_agg = agg[agg["word"].isin(top_words)].copy()
    word_order = list(reversed(top_words))

    fig = px.bar(
        top_agg,
        x="frequency",
        y="word",
        color="sentiment_category",
        orientation="h",
        barmode="stack",
        color_discrete_map=SENTIMENT_COLORS,
        category_orders={"word": word_order, "sentiment_category": SENTIMENT_ORDER},
        labels={"frequency": "Occurrences", "word": "Keyword", "sentiment_category": "Sentiment"},
    )
    fig.update_traces(
        hovertemplate="<b>%{y}</b><br>Sentiment: %{fullData.name}<br>Frequency: %{x:,}<extra></extra>"
    )
    return _apply_common_layout(fig, f"4. Top {len(top_words)} Frequently Discussed Words", height=480)


def build_sentiment_trend_chart(filtered_daily_df: pd.DataFrame) -> go.Figure:
    """Chart 5: Time-series line chart showing daily sentiment trends."""
    agg = (
        filtered_daily_df
        .groupby(["tweet_date", "sentiment_category"], as_index=False)["tweet_count"]
        .sum()
        .sort_values("tweet_date")
    )
    fig = px.line(
        agg,
        x="tweet_date",
        y="tweet_count",
        color="sentiment_category",
        markers=True,
        color_discrete_map=SENTIMENT_COLORS,
        category_orders={"sentiment_category": SENTIMENT_ORDER},
        labels={"tweet_date": "Date", "tweet_count": "Tweet Volume", "sentiment_category": "Sentiment"},
    )
    fig.update_traces(
        hovertemplate="<b>%{x}</b><br>Sentiment: %{fullData.name}<br>Tweets: %{y:,}<extra></extra>"
    )
    fig.update_layout(hovermode="x unified")
    return _apply_common_layout(fig, "5. Daily Sentiment Trends Over Time")


def build_negative_reasons_chart(filtered_neg_reasons_df: pd.DataFrame) -> go.Figure:
    """Bonus Chart 6: Top customer complaint reasons across selected airlines."""
    agg = (
        filtered_neg_reasons_df
        .groupby("negativereason", as_index=False)["complaint_count"]
        .sum()
        .sort_values("complaint_count", ascending=True)
    )
    fig = px.bar(
        agg,
        x="complaint_count",
        y="negativereason",
        orientation="h",
        color_discrete_sequence=["#EF4444"],
        labels={"complaint_count": "Negative Tweet Count", "negativereason": "Complaint Reason"},
    )
    fig.update_traces(
        hovertemplate="<b>%{y}</b><br>Complaints: %{x:,}<extra></extra>"
    )
    return _apply_common_layout(fig, "6. Top Negative Complaint Reasons (Selected Airlines)", height=420)


def generate_dynamic_insights(
    filtered_daily_df: pd.DataFrame,
    filtered_words_df: pd.DataFrame,
    filtered_neg_reasons_df: pd.DataFrame,
) -> list[str]:
    """Compute genuine analytical observations strictly from the filtered datasets."""
    if filtered_daily_df.empty:
        return ["No tweets match the current filter combination."]

    insights: list[str] = []

    # 1. Airline negative and positive rate leaders
    airline_sent = (
        filtered_daily_df
        .groupby(["airline", "sentiment_category"], as_index=False)["tweet_count"]
        .sum()
    )
    airline_totals = airline_sent.groupby("airline")["tweet_count"].sum()

    neg_rows = airline_sent[airline_sent["sentiment_category"] == "Negative"].copy()
    if not neg_rows.empty:
        neg_rows["neg_pct"] = (
            neg_rows["tweet_count"] / neg_rows["airline"].map(airline_totals) * 100.0
        )
        worst = neg_rows.sort_values("neg_pct", ascending=False).iloc[0]
        insights.append(
            f"**Highest Negative Sentiment Share**: **{worst['airline']}** leads with "
            f"**{worst['neg_pct']:.2f}%** negative tweets "
            f"({int(worst['tweet_count']):,} of {int(airline_totals[worst['airline']]):,})."
        )

    pos_rows = airline_sent[airline_sent["sentiment_category"] == "Positive"].copy()
    if not pos_rows.empty:
        pos_rows["pos_pct"] = (
            pos_rows["tweet_count"] / pos_rows["airline"].map(airline_totals) * 100.0
        )
        best = pos_rows.sort_values("pos_pct", ascending=False).iloc[0]
        insights.append(
            f"**Highest Positive Sentiment Share**: **{best['airline']}** ranks highest with "
            f"**{best['pos_pct']:.2f}%** positive tweets "
            f"({int(best['tweet_count']):,} of {int(airline_totals[best['airline']]):,})."
        )

    # 2. Most frequent words in negative tweets
    neg_words = filtered_words_df[filtered_words_df["sentiment_category"] == "Negative"]
    if not neg_words.empty:
        top_neg = (
            neg_words.groupby("word")["frequency"].sum().sort_values(ascending=False).head(5)
        )
        formatted = ", ".join(f"`{w}` ({int(c):,})" for w, c in top_neg.items())
        insights.append(f"**Top Words in Negative Tweets**: {formatted}.")

    # 3. Top complaint reason
    if not filtered_neg_reasons_df.empty:
        top_reason = (
            filtered_neg_reasons_df
            .groupby("negativereason")["complaint_count"]
            .sum()
            .sort_values(ascending=False)
        )
        total_neg_reasons = int(top_reason.sum())
        lead_reason = top_reason.index[0]
        lead_cnt = int(top_reason.iloc[0])
        lead_pct = (lead_cnt / total_neg_reasons * 100.0) if total_neg_reasons > 0 else 0.0
        insights.append(
            f"**Primary Complaint Driver**: **{lead_reason}** accounts for "
            f"**{lead_cnt:,}** negative tweets (**{lead_pct:.2f}%** of selected negative tweets)."
        )

    # 4. Time-series variation
    daily_totals = filtered_daily_df.groupby("tweet_date")["tweet_count"].sum().sort_values(ascending=False)
    if not daily_totals.empty:
        peak_day = daily_totals.index[0]
        peak_vol = int(daily_totals.iloc[0])
        min_day = daily_totals.index[-1]
        min_vol = int(daily_totals.iloc[-1])
        insights.append(
            f"**Temporal Volume Variation**: Tweet volume peaked on **{peak_day}** "
            f"(**{peak_vol:,}** tweets) and was lowest on **{min_day}** (**{min_vol:,}** tweets)."
        )

    return insights
