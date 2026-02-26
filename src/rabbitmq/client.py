# src/rabbitmq/client.py
"""RabbitMQ 连接管理（pika）"""
import os
import logging
import yaml

logger = logging.getLogger(__name__)

try:
    import pika
    PIKA_AVAILABLE = True
except ImportError:
    PIKA_AVAILABLE = False
    logger.warning("pika 未安装，请运行: pip install pika>=1.3.0")


def _load_config() -> dict:
    base = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = os.path.join(base, "config", "rabbitmq_config.yaml")
    try:
        with open(path) as f:
            return yaml.safe_load(f).get("rabbitmq", {})
    except FileNotFoundError:
        return {"host": "localhost", "port": 5672, "username": "guest", "password": "guest"}


class RabbitMQClientManager:
    def __init__(self, config: dict = None):
        if not PIKA_AVAILABLE:
            raise ImportError("请先安装 pika: pip install pika>=1.3.0")
        self.config = config or _load_config()

    def new_connection(self) -> "pika.BlockingConnection":
        """创建新连接（每次使用完毕后关闭）"""
        c = self.config
        credentials = pika.PlainCredentials(
            c.get("username", "guest"),
            c.get("password", "guest"),
        )
        params = pika.ConnectionParameters(
            host=c.get("host", "localhost"),
            port=c.get("port", 5672),
            virtual_host=c.get("virtual_host", "/"),
            credentials=credentials,
            heartbeat=c.get("heartbeat", 60),
            connection_attempts=c.get("connection_attempts", 3),
            retry_delay=c.get("retry_delay", 2),
            socket_timeout=c.get("socket_timeout", 5),
        )
        return pika.BlockingConnection(params)

    def management_url(self) -> str:
        c = self.config
        return f"http://{c.get('host','localhost')}:{c.get('management_port',15672)}"


_mgr: RabbitMQClientManager = None


def get_rabbitmq_connection() -> RabbitMQClientManager:
    global _mgr
    if _mgr is None:
        _mgr = RabbitMQClientManager()
    return _mgr
