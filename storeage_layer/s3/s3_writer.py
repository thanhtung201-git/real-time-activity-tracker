from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.functions import col
from typing import Optional, List
import os
import re

from storeage_layer.base import BaseWriter
from storeage_layer.config import (
    S3_BUCKET,
    S3_CHECKPOINT_BASE,
    S3_FILE_FORMAT,
    S3_WRITE_MODE
)
from logs.logger_config import setup_logger

script_name = os.path.splitext(os.path.basename(__file__))[0]
logger = setup_logger(script_name, __file__)


class S3Writer(BaseWriter):

    def write(
        self,
        df: DataFrame,
        path_suffix: str,
        partition_cols: Optional[List[str]] = None,
        is_aggregation: bool = False
    ) -> Optional[StreamingQuery]:

        self.validate(df)

        safe_name = re.sub(r"[^a-zA-Z0-9_/]", "_", path_suffix.strip())
        output_path = os.path.join(S3_BUCKET, safe_name)
        checkpoint = os.path.join(S3_CHECKPOINT_BASE, safe_name)

        logger.info(f"S3 path: {output_path}")
        logger.info(f"Checkpoint: {checkpoint}")
        logger.info(f"Aggregation: {is_aggregation}")

        # ===============================
        # STREAMING + AGGREGATION
        # ===============================
        if df.isStreaming and is_aggregation:

            def foreach_batch_writer(batch_df: DataFrame, batch_id: int):
                logger.info(f"Writing batch {batch_id} to S3 (aggregation)")
                logger.info(f"Schema:\n{batch_df._jdf.schema().treeString()}")

                # ---- Handle window column ----
                if "window" in batch_df.columns:
                    batch_df = (
                        batch_df
                        .withColumn("window_start", col("window.start"))
                        .withColumn("window_end", col("window.end"))
                        .drop("window")
                    )

                writer = (
                    batch_df.write
                    .format(S3_FILE_FORMAT)
                    .mode("append")
                )

                if partition_cols:
                    writer = writer.partitionBy(*partition_cols)

                writer.save(output_path)

            return (
                df.writeStream
                  .foreachBatch(foreach_batch_writer)
                  .option("checkpointLocation", checkpoint)
                  .start()
            )

        # ===============================
        # STREAMING RAW DATA
        # ===============================
        if df.isStreaming:
            writer = df.writeStream

            if partition_cols:
                writer = writer.partitionBy(*partition_cols)

            return (
                writer
                    .format(S3_FILE_FORMAT)
                    .outputMode("append")
                    .option("checkpointLocation", checkpoint)
                    .start(output_path)
            )

        # ===============================
        # BATCH
        # ===============================
        writer = (
            df.write
              .format(S3_FILE_FORMAT)
              .mode(S3_WRITE_MODE)
        )

        if partition_cols:
            writer = writer.partitionBy(*partition_cols)

        writer.save(output_path)

        return None
