# src/kafka/client.py
"""
Kafka 连接与配置管理
"""
import os
import logging
import yaml

logger = logging.getLogger(__name__)

# 抑制 kafka-python 连接失败时的 ERROR 日志噪音（连接拒绝属正常的服务未启动情况）
logging.getLogger("kafka.conn").setLevel(logging.CRITICAL)
logging.getLogger("kafka.client").setLevel(logging.CRITICAL)
logging.getLogger("kafka.producer.kafka").setLevel(logging.CRITICAL)

try:
    from kafka import KafkaProducer, KafkaConsumer
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    logger.warning("kafka-python 未安装，请运行: pip install kafka-python>=2.0.0")


def _load_config() -> dict:
    base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    config_path = os.path.join(base_dir, "config", "kafka_config.yaml")
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f).get("kafka", {})
    except FileNotFoundError:
        logger.warning(f"配置文件未找到，使用默认 Kafka 配置")
        return {
            "bootstrap_servers": ["localhost:9092"],
            "producer": {},
            "consumer": {"group_id": "lihong-demo-group"},
        }


class KafkaClientManager:
    """Kafka 客户端管理器"""

    def __init__(self, config: dict = None):
        if not KAFKA_AVAILABLE:
            raise ImportError("请先安装 kafka-python: pip install kafka-python>=2.0.0")
        self.config = config or _load_config()
        self._servers = self.config.get("bootstrap_servers", ["localhost:9092"])
        if isinstance(self._servers, list):
            self._servers_str = self._servers
        else:
            self._servers_str = [self._servers]

    def create_producer(self, **extra_kwargs) -> "KafkaProducer":
        """创建生产者"""
        import json
        pc = self.config.get("producer", {})
        kwargs = {
            "bootstrap_servers": self._servers_str,
            "value_serializer": lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            "key_serializer": lambda k: k.encode("utf-8") if k else None,
            "acks": pc.get("acks", "all"),
            "retries": pc.get("retries", 3),
            "linger_ms": pc.get("linger_ms", 10),
            "batch_size": pc.get("batch_size", 16384),
        }
        kwargs.update(extra_kwargs)
        return KafkaProducer(**kwargs)

    def create_consumer(self, topics, group_id: str = None, **extra_kwargs) -> "KafkaConsumer":
        """创建消费者"""
        import json
        cc = self.config.get("consumer", {})
        kwargs = {
            "bootstrap_servers": self._servers_str,
            "group_id": group_id or cc.get("group_id", "lihong-demo-group"),
            "auto_offset_reset": cc.get("auto_offset_reset", "earliest"),
            "enable_auto_commit": cc.get("enable_auto_commit", True),
            "value_deserializer": lambda v: json.loads(v.decode("utf-8")) if v else None,
            "consumer_timeout_ms": 3000,  # 无消息时超时，避免阻塞
        }
        kwargs.update(extra_kwargs)
        if isinstance(topics, str):
            topics = [topics]
        return KafkaConsumer(*topics, **kwargs)

    def create_admin(self) -> "KafkaAdminClient":
        """创建 Admin 客户端"""
        return KafkaAdminClient(bootstrap_servers=self._servers_str)

    def ensure_topic(self, topic: str, num_partitions: int = 3, replication_factor: int = 1):
        """确保 Topic 存在（不存在则创建）"""
        admin = self.create_admin()
        try:
            topic_obj = NewTopic(
                name=topic,
                num_partitions=num_partitions,
                replication_factor=replication_factor,
            )
            admin.create_topics([topic_obj])
            logger.info(f"Topic 已创建: {topic}")
        except TopicAlreadyExistsError:
            logger.debug(f"Topic 已存在: {topic}")
        except Exception as e:
            logger.warning(f"创建 Topic 失败（可能已存在）: {e}")
        finally:
            admin.close()


_manager: KafkaClientManager = None


def _get_manager() -> KafkaClientManager:
    global _manager
    if _manager is None:
        _manager = KafkaClientManager()
    return _manager


def get_kafka_producer(**kwargs) -> "KafkaProducer":
    return _get_manager().create_producer(**kwargs)


def get_kafka_consumer(topics, group_id: str = None, **kwargs) -> "KafkaConsumer":
    return _get_manager().create_consumer(topics, group_id=group_id, **kwargs)
