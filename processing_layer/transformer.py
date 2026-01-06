from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    when,
    lit,
    to_date,
    hour,
    current_timestamp
)
from logs.logger_config import setup_logger
import os

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

#Làm sach và chuẩn hóa dữ liệu cho phù hợp
def transformer_events(df: DataFrame) -> DataFrame:
    try:
        logger.info(f"Bắt đầu transform")
        #Xử lý giá trị thiếu
        df = (
            df.withColumn("action",when(col("action").isNull(),lit("unknown")).otherwise(col("action")))
            .withColumn("ref_type",when(col("ref_type").isNull(), lit("unknown")).otherwise(col("ref_type")))
        )

        #Thêm cột ngày mới
        df = df.withColumn("event_date",to_date(col("created_at")))

        #Thêm cột giờ
        df = df.withColumn("event_hour",hour(col("created_at")))

        #THời điểm xử lý mỗi bản ghi
        df = df.withColumn("processing_time",current_timestamp())


        return df
    except Exception as e:
        logger.error(f"Lỗi : {e}")
        raise

