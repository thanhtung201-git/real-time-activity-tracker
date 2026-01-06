from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery
from typing import Optional
import os
import re
import time
from storeage_layer.base import BaseWriter
from storeage_layer.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_OUTPUT_TOPIC_PREFIX
)
from logs.logger_config import setup_logger
from observability.metrics_logger import log_metric

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

class KafkaWriter(BaseWriter):

    def write(self, df: DataFrame, topic_suffix: str) -> Optional[StreamingQuery]:

        logger.info(f"Bắt đầu KafkaWriter")
        self.validate(df)

        safe_name = re.sub(r'[^a-zA-Z0-9_]', '_', topic_suffix)
        topic = f"{KAFKA_OUTPUT_TOPIC_PREFIX}{safe_name}"
        checkpoint = os.path.join("checkpoints", "kafka", safe_name)

        logger.info(f"Kafka topic          : {topic}")
        logger.info(f"Kafka bootstrap      : {KAFKA_BOOTSTRAP_SERVERS}")
        logger.info(f"Checkpoint location  : {checkpoint}")
        logger.info("Output mode          : update")

        if not df.isStreaming:
            logger.error(f"chưa được truyền tải")
            raise ValueError("KafkaWriter chỉ dùng cho streaming DataFrame")

        def foreach_batch_writer(batch_df: DataFrame, batch_id: int):

            start_time = time.time()
            batch_df.cache()
            records_in = batch_df.count()

            log_metric(
                metric="records_in",
                value=records_in,
                layer="storage",
                batch_id=batch_id,
                extra={
                    "sink": "postgres",
                    "topic": topic
                }
            )
            # Kafka yêu cầu value phải là STRING hoặc BINARY
            kafka_df = batch_df.selectExpr(
                "CAST(NULL AS STRING) AS key",
                "to_json(struct(*)) AS value"
            )

            (
                kafka_df.write
                .format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
                .option("topic", topic)
                .save()
            )

            batch_df.unpersist()
            duration = round(time.time() - start_time, 3)

            log_metric(
                metric="batch_duration",
                value=duration,
                layer="storage",
                batch_id=batch_id,
                extra={
                    "sink": "postgres",
                    "topic": topic
                }
            )



        try:
            query = (
                df.writeStream
                .foreachBatch(foreach_batch_writer)
                .option("checkpointLocation", checkpoint)
                .outputMode("update")
                .start()
            )

            logger.info(f"KafkaWriter đã chạy thành công")
            return query

        except Exception as e:
            logger.exception(f"Lỗi  : {e}")
            raise