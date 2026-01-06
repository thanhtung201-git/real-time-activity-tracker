import subprocess
import sys
import time

from ingestion_layer.kafka_producer import run_producer
from processing_layer.spark_session import get_spark
from processing_layer.pipeline import build_processing_pipeline
from storeage_layer.console import ConsoleWriter
from storeage_layer.postgres import PostgresWriter
from storeage_layer.kafka import KafkaWriter
from storeage_layer.s3 import S3Writer

#chạy kafka ở một processing riêng
def start_producer():

    return subprocess.Popen(
        [sys.executable, "ingestion_layer/kafka_producer.py"]
    )
#kafka_reader -> transformer -> aggregations
def main():

    #----------Extract--------------------
    #chạy kafka lấy dữ liệu
    producer_process = start_producer()
    print("✅ Kafka Producer started")

    #Đợi Kafka có data
    time.sleep(10)


    #-----------Tranform------------------
    #Khởi tạo và cấu hình spark
    spark = get_spark()

    #Phân tích và tổng hợp dữ liệu
    metrics = build_processing_pipeline(spark)


    #-----------Load----------------------
    #Lưu dư liệu
    writer = ConsoleWriter()
    pg_writer = PostgresWriter()
    kafka_writer = KafkaWriter()
    s3_writer = S3Writer()
    queries = []

    for name, df in metrics.items():
        print(f"🚀 Starting streaming metric: {name}")

        #-------Console Sink---------------
        q_console = writer.write(df, name)
        queries.append(q_console)

        #-------Postgres Sink--------------
        q_pg = pg_writer.write(df,table_name= name)
        queries.append(q_pg)

        #-------Kafka sink-----------------
        q_kafka = kafka_writer.write(df, topic_suffix=name)
        queries.append(q_kafka)

        # -------S3 sink-----------------
        #q_s3 = s3_writer.write(
            #df=df,
            #path_suffix=f"aggregations/{name}",
            #is_aggregation=True
        #)
        #if q_s3:
            #queries.append(q_s3)

        # Wait for all streaming queries
    for q in queries:
        if q is not None:
            q.awaitTermination()
    producer_process.terminate()

if __name__ == "__main__":
    main()