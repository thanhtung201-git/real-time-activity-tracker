import streamlit as st

from data_loader import load_table
from config import TABLES
from chart import (
    chart_activity_by_hour,
    chart_hot_repositories,
    chart_active_developers,
    chart_event_type_distribution
)


st.set_page_config(
    page_title="GitHub Real-Time Activity Dashboard",
    layout="wide"
)


@st.cache_data(ttl=60)
def load_all_data():
    return {
        "activity_by_hour": load_table(TABLES["activity_by_hour"]),
        "hot_repositories": load_table(TABLES["hot_repositories"]),
        "active_developers": load_table(TABLES["active_developers"]),
        "event_type_distribution": load_table(TABLES["event_type_distribution"]),
    }


st.title("GitHub Real-Time Activity Dashboard")
st.markdown("Streaming data from GitHub events (Kafka → Spark → PostgreSQL)")

data = load_all_data()

st.subheader("Activity by Hour")
st.plotly_chart(
    chart_activity_by_hour(data["activity_by_hour"]),
    use_container_width=True
)

st.subheader(" Hot Repositories")
st.plotly_chart(
    chart_hot_repositories(data["hot_repositories"]),
    use_container_width=True
)

st.subheader(" Active Developers")
st.plotly_chart(
    chart_active_developers(data["active_developers"]),
    use_container_width=True
)

st.subheader("📦 Event Type Distribution")
st.plotly_chart(
    chart_event_type_distribution(data["event_type_distribution"]),
    use_container_width=True
)
