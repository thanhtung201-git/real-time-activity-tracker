from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from processing_layer.data_quality import apply_data_quality_checks
from processing_layer.kafka_reader import read_kafka
from processing_layer.transformer import transformer_events
from processing_layer.aggregations import (
    agg_activity_by_hour,
    agg_hot_repo,
    agg_active_developers,
    agg_event_type_distribution
)
from logs.logger_config import setup_logger
import os
from typing import Dict

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

#kafka_reader -> transformer -> aggregations
def build_processing_pipeline(spark : SparkSession) ->Dict[str,DataFrame]:
    try :
        logger.info(f"Bắt đầu quá trình Processing  ")

        logger.info(f"Đọc data từ Kafka")
        #Đoc dữ liệu từ kafka
        df = read_kafka(spark)

        logger.info(f"Bắt đầu quá trình transform")
        #làm sạch và chuẩn hóa
        clean_df = transformer_events(df)

        #Kiểm tra dữ liệu
        valid_df, invalid_df = apply_data_quality_checks(clean_df)


        logger.info(f"Thực hiện tính toán")
        #xây dựng aggregation

        # Xây dựng aggregation
        metrics = {
            "agg_activity_by_hour": agg_activity_by_hour(valid_df),
            "agg_hot_repo": agg_hot_repo(valid_df),
            "agg_active_developers": agg_active_developers(valid_df),
            "agg_event_type_distribution": agg_event_type_distribution(valid_df),
        }


        logger.info("Xây dựng thành công")
        return metrics
    except Exception as e:
        logger.error(f"Lỗi : {e}")
        raise
