import plotly.express as px
import pandas as pd


def chart_activity_by_hour(df: pd.DataFrame):
    fig = px.bar(
        df,
        x="event_hour",
        y="total_events",
        title="GitHub Activity by Hour",
        labels={
            "event_hour": "Hour",
            "total_events": "Total Events"
        }
    )
    fig.update_layout(xaxis_tickmode="linear")
    return fig


def chart_hot_repositories(df: pd.DataFrame, top_n: int = 10):
    df_top = (
        df.sort_values("repo_event_count", ascending=False)
          .head(top_n)
    )

    fig = px.bar(
        df_top,
        x="repo_name",
        y="repo_event_count",
        title=f"Top {top_n} Hot Repositories",
        labels={
            "repo_name": "Repository",
            "repo_event_count": "Event Count"
        }
    )
    fig.update_layout(xaxis_tickangle=-45)
    return fig


def chart_active_developers(df: pd.DataFrame, top_n: int = 10):
    df_top = (
        df.sort_values("activity_count", ascending=False)
          .head(top_n)
    )

    fig = px.bar(
        df_top,
        x="actor_login",
        y="activity_count",
        title=f"Top {top_n} Active Developers",
        labels={
            "actor_login": "Developer",
            "activity_count": "Activity Count"
        }
    )
    fig.update_layout(xaxis_tickangle=-45)
    return fig


def chart_event_type_distribution(df: pd.DataFrame):
    fig = px.pie(
        df,
        names="event_type",
        values="event_count",
        title="Event Type Distribution"
    )
    return fig
