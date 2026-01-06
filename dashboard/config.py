APP_CONFIG = {
    "title": "GitHub Activity Dashboard",
    "layout": "wide",
    "page_icon": "📊"
}


POSTGRES_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "database": "github_event_db",
    "user": "postgres",
    "password": "thanhtung11"
}


TABLES = {
    "activity_by_hour": "agg_activity_by_hour",
    "event_type_distribution": "agg_event_type_distribution",
    "hot_repositories": "agg_hot_repo",
    "active_developers": "agg_active_developers"
}

CHART_CONFIG = {
    "height": 400
}
