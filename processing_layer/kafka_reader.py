from pyspark.sql import DataFrame
from pyspark.sql.functions import from_json, col
from logs.logger_config import setup_logger
from processing_layer.schema import GitHubEventSchema
from processing_layer.config import *

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

#Đọc dữ liệu luồng từ Kafka
def read_kafka(spark) -> DataFrame:
    try :

        logger.info("Bắt đầu đọc từ luồng dữ liệu Kafka")
        logger.info(f"Kafka bootstrap servers: {KAFKA_BOOTSTRAP_SERVERS}")
        logger.info(f"Kafka topic: {KAFKA_TOPIC}")
        logger.info(f"Starting offsets: {KAFKA_STARTING_OFFSETS}")

        df_raw = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets",KAFKA_STARTING_OFFSETS)
            .option("failOnDataLoss", "false")
            .load()

        )

        logger.info("Kết nối kafka thành công ")
        # chuyển đổi dữ liệu lấy được ở dạng bytes -> string
        df = df_raw.selectExpr("CAST(value AS STRING)")

        value_df = df.select(from_json(col("value"),GitHubEventSchema).alias("data"))\
                    .select("data.*")
        return value_df
    except Exception as e:
        logger.error(f"Lỗi : {e}")
        raise