import os

ENV = os.getenv("ENV","dev")

#SPARK

SPARK_APP_NAME = f"github-activity-processing-{ENV}"

SPARK_CONFIG = {
    "spark.sql.shuffle.partitions": "4",
    "spark.streaming.stopGracefullyOnShutdown": "true" ,
    "spark.jars.packages": "org.apache.spark:spark-sql-kafka-0-10_2.13:3.5.1,org.postgresql:postgresql:42.7.1",
    "spark.hadoop.fs.s3a.aws.credentials.provider":"com.amazonaws.auth.DefaultAWSCredentialsProviderChain"

}

#KAFKA

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092")

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC","github_events")

KAFKA_STARTING_OFFSETS = "earliest"

#POSTGRESSQL

CHECKPOINT_LOCATION = f"/tmp/spark_checkpoints/github/{ENV}"

POSTGRES_JDBC_URL = os.getenv(
    "POSTGRES_JDBC_URL",
    "jdbc:postgresql://localhost:5432/github"
)

POSTGRES_TABLE_EVENTS = "github_event_metrics"

POSTGRES_PROPERTIES = {
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
    "driver": "org.postgresql.Driver"
}