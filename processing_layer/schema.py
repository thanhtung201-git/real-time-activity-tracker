from pyspark.sql.types import StructType, StructField, StringType, LongType ,TimestampType


GitHubEventSchema = StructType([
    # ===== Core event identity =====
    StructField("event_id", StringType(), nullable=False),
    StructField("event_type", StringType(), nullable=True),

    # ===== Actor =====
    StructField("actor_login", StringType(), nullable=True),
    StructField("actor_id", LongType(), nullable=True),

    # ===== Repository =====
    StructField("repo_name", StringType(), nullable=True),
    StructField("repo_id", LongType(), nullable=True),

    # ===== Optional GitHub fields =====
    StructField("action", StringType(), nullable=True),
    StructField("ref_type", StringType(), nullable=True),

    # ===== Time semantics =====
    # Event time (used for window aggregation)
    StructField("created_at", TimestampType(), nullable=False),
    StructField("ingestion_time", TimestampType(), nullable=True)
])
