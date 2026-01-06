from pyspark.sql import SparkSession
from processing_layer.config import SPARK_APP_NAME , SPARK_CONFIG
from logs.logger_config import setup_logger
import os

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

def get_spark() -> SparkSession :
    try:
        logger.info(f"Bắt đầu quá trình khởi tạo SparkSession")
        logger.info(f"Spark App Name: {SPARK_APP_NAME}")

        builder = SparkSession.builder .appName(SPARK_APP_NAME)

        #Áp dụng cấu hình trong config
        for key , value in SPARK_CONFIG.items() :
            builder = builder.config(key,value)

        spark = builder.getOrCreate()

        #set mức độ thông báo
        spark.sparkContext.setLogLevel("Warn")

        logger.info("SparkSession đã được khởi tạo")
        logger.info(f"Spark version: {spark.version}")
        logger.info(f"Spark master: {spark.sparkContext.master}")

        return spark
    except Exception as e:
        logger.error(f"Không thể khởi tạo SparkSession , Lỗi  : {e}")
        raise