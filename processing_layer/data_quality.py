from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp
)
from typing import Tuple, Set
from logs.logger_config import setup_logger
import os

script_name = os.path.splitext(os.path.basename(__file__))[0]
logger = setup_logger(script_name, __file__)

EXPECTED_COLUMNS: Set[str] = {
    "event_id",
    "event_type",
    "actor_login",
    "actor_id",
    "repo_name",
    "repo_id",
    "action",
    "ref_type",
    "created_at",
    "ingestion_time"
}

MANDATORY_COLUMNS = [
    "event_id",
    "created_at"
]

BUSINESS_COLUMNS = [
    "event_type",
    "actor_login",
    "repo_name"
]

def apply_data_quality_checks(df: DataFrame) -> Tuple[DataFrame, DataFrame]:

    logger.info(f"Bắt đầu quá trình kiểm tra dữ liệu ")

    incoming_columns = set(df.columns)

    #Lấy những cột bị thiếu
    missing_cols = EXPECTED_COLUMNS - incoming_columns

    #Lấy những cột bị thừa
    extra_cols = incoming_columns - EXPECTED_COLUMNS

    if missing_cols:
        logger.warning(f"Phát hiện sư thay đổi - thiếu cột: {missing_cols}")

    if extra_cols:
        logger.info(f"Đã phát hiện cột bị thừa: {extra_cols}")



    for col_name in MANDATORY_COLUMNS:
        if col_name not in incoming_columns:
            logger.critical(f"Thiếu cột bắt buộc: {col_name} - Từ chối Batch")

            #Lưu những bản ghi bị lỗi
            invalid_df = df.withColumn("dq_error", lit("MISSING_MANDATORY_COLUMN"))\
                          .withColumn("dq_time", current_timestamp())


            empty_df = df.sparkSession.createDataFrame([], df.schema)
            return empty_df, invalid_df

    #Kiểm tra giá trị rỗng

    null_condition = None
    for c in MANDATORY_COLUMNS:
        cond = col(c).isNull()
        null_condition = cond if null_condition is None else null_condition | cond

    invalid_df = (
        df.filter(null_condition)
        .withColumn("dq_error", lit("NULL_MANDATORY_FIELD"))
        .withColumn("dq_time", current_timestamp())
    )

    valid_df = df.filter(~null_condition)

    for c in BUSINESS_COLUMNS:
        if c in incoming_columns:
            logger.info(f"Áp dụng kiểm tra business field: {c}")




    logger.info("Hoàn tất kiểm tra")

    return valid_df, invalid_df