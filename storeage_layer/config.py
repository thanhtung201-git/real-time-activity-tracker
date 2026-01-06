import os

POSTGRES_TABLE_EVENTS = "github_event_db"

POSTGRES_JDBC_URL = os.getenv(
    "POSTGRES_JDBC_URL",
    "jdbc:postgresql://localhost:5432/github_event_db"
)

POSTGRES_PROPERTIES = {
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "thanhtung11"),
    "driver": "org.postgresql.Driver"
}

#KAFKA
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_OUTPUT_TOPIC_PREFIX = "github_metric_"



# S3
S3_BUCKET = "s3-github-event"
S3_LAYER = "processed"   # raw | processed | curated
S3_DATASET = "github_events"

S3_CHECKPOINT_BASE = "checkpoints/s3"

S3_WRITE_MODE = "append"        # append | overwrite
S3_FILE_FORMAT = "parquet"