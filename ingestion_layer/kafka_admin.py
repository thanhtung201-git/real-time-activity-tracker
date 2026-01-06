from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError
from logs.logger_config import setup_logger
from ingestion_layer.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
import os

# Lấy đúng tên file module, KHÔNG phụ thuộc vào main
script_name = os.path.splitext(os.path.basename(__file__))[0]

# Sử dụng tên file (script_name) làm tên logger
logger = setup_logger(script_name, __file__)

#Tạo kafka nếu chưa tồn tại
def create_topic(topic_name:str,num_partition : int =3,replication_factor: int = 1):
    admin_client = KafkaAdminClient(
        bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS,
        client_id = "topic_creator"
    )
    topic = NewTopic(
        name=topic_name,
        num_partitions=num_partition,
        replication_factor=replication_factor
    )
    try:
        admin_client.create_topics(
            new_topics=[topic],
            validate_only=False
        )
        logger.info(f"Topic '{topic_name}' tạo thành công ")

    except TopicAlreadyExistsError:
        logger.info(
            f"Topic '{topic_name}' đã tồn tại "
            f"Đang gửi message vào topic"
        )

    except Exception as e:
        logger.exception(f"Lỗi tạo: {e}")

    finally:
        admin_client.close()
