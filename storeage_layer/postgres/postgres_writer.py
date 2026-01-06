from pyspark.sql import DataFrame
from pyspark.sql.streaming import StreamingQuery
from typing import Optional
from pyspark.sql.types import StructType
import re

from storeage_layer.base import BaseWriter
from storeage_layer.config import (
    POSTGRES_JDBC_URL,
    POSTGRES_PROPERTIES
)
from logs.logger_config import setup_logger
import os
import time
from observability.metrics_logger import log_metric

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

class PostgresWriter(BaseWriter):

    def _flatten_struct_columns(self, df: DataFrame) -> DataFrame:

        for field in df.schema.fields:
            if isinstance(field.dataType, StructType):
                struct_col = field.name
                for subfield in field.dataType.fields:
                    df = df.withColumn(
                        f"{struct_col}_{subfield.name}",
                        df[struct_col][subfield.name]
                    )
                df = df.drop(struct_col)
        return df

    def write(self,df: DataFrame,table_name:str) -> Optional[StreamingQuery]:

        logger.info(f"Bắt đầu PostgresWriter")
        self.validate(df)

        safe_name = re.sub(r'[^a-zA-Z0-9_]', '_', table_name.strip())
        checkpoint = os.path.join("checkpoints", safe_name)

        logger.info(f"Target table        : {table_name}")
        logger.info(f"Checkpoint location : {checkpoint}")
        logger.info(f"Streaming mode      : {df.isStreaming}")

        if df.isStreaming:

            def foreach_batch_writer(batch_df: DataFrame, batch_id: int):
                logger.debug(f"Processing batch_id={batch_id}")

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
                        "table": table_name
                    }
                )

                clean_df = self._flatten_struct_columns(batch_df)
                (
                    clean_df.write
                    .jdbc(
                        url=POSTGRES_JDBC_URL,
                        table=table_name,
                        mode="append",
                        properties=POSTGRES_PROPERTIES
                    )
                )
                logger.debug(f"Finished batch_id={batch_id}")
                batch_df.unpersist()
                duration = round(time.time() - start_time, 3)

                log_metric(
                    metric="batch_duration",
                    value=duration,
                    layer="storage",
                    batch_id=batch_id,
                    extra={
                        "sink": "postgres",
                        "table": table_name
                    }
                )
            try:
                query = (
                    df.writeStream
                    .outputMode("update")
                    .foreachBatch(foreach_batch_writer)
                    .option("checkpointLocation", checkpoint)
                    .start()
                )

                logger.info("Lưu thành công vào PostgresSQL")
                return query

            except Exception as e:
                logger.exception(f"Lỗi : {e}")
                raise

        else:
            logger.info("Đang chạy batch mode (overwrite)")
            clean_df = self._flatten_struct_columns(df)

            (
                clean_df.write
                .jdbc(
                    url=POSTGRES_JDBC_URL,
                    table=table_name,
                    mode="overwrite",
                    properties=POSTGRES_PROPERTIES
                )
            )
            return None
