import json
from typing import Any
import os
from logs.logger_config import setup_logger
from kafka import KafkaProducer
from ingestion_layer.config import GITHUB_API ,POOL_INTERVAL
from ingestion_layer.kafka_admin import create_topic
from ingestion_layer.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from ingestion_layer.extract_api import get_api
from ingestion_layer.parser import parse_event
import time

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

#chuyển đổi dữ liệu sang dạng bytes cho kafka nhận
def json_serializer(value : Any) -> bytes :
    return json.dumps(value,default = str).encode("utf-8")

#cấu hình
def create_producer()->KafkaProducer:

    #Tạo tên topic nếu chưa tạo
    create_topic(KAFKA_TOPIC)

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=json_serializer,
        acks="all",
        retries=5,
        linger_ms=50
    )
    return producer
#Gửi message
def send_messages(producer:KafkaProducer,messages:dict) :
    producer.send(topic=KAFKA_TOPIC, value=messages)

def run_producer():
    producer = create_producer()
    logger.info(f"Kafka Producer sẵn sàng")
    try:
        etag = None

        while True:
            raw_events, etag = get_api(etag)

            if not raw_events:
                time.sleep(POOL_INTERVAL)
                continue

            for raw in raw_events:
                parsed_event = parse_event(raw)
                if not parsed_event:
                    continue
                send_messages(producer, parsed_event.to_dict())

            producer.flush()
            time.sleep(POOL_INTERVAL)

    except KeyboardInterrupt:
        logger.warning("Producer stopped by user")

    except Exception as e:
        logger.exception(f"Producer error: {e}")

    finally:
        producer.flush()
        producer.close()
        logger.info("Kafka Producer closed")

if __name__ == "__main__":
    run_producer()