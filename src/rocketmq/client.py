# src/rocketmq/client.py
"""
RocketMQ 客户端管理（rocketmq-client-python 5.x gRPC Proxy 模式）
安装：pip install rocketmq>=0.3.0
"""
import os
import logging
import yaml

logger = logging.getLogger(__name__)

try:
    from rocketmq.client import Producer, PushConsumer, ConsumeStatus, Message
    ROCKETMQ_AVAILABLE = True
except ImportError:
    try:
        # 尝试 rocketmq 5.x 新包
        import rocketmq
        ROCKETMQ_AVAILABLE = True
    except ImportError:
        ROCKETMQ_AVAILABLE = False
        logger.warning("rocketmq 未安装，请运行: pip install rocketmq>=0.3.0")


def _load_config() -> dict:
    base = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = os.path.join(base, "config", "rocketmq_config.yaml")
    try:
        with open(path) as f:
            return yaml.safe_load(f).get("rocketmq", {})
    except FileNotFoundError:
        return {"endpoints": "localhost:8081", "namespace": "lihong"}


class RocketMQClientManager:
    """RocketMQ 配置封装（实际 Producer/Consumer 在各使用模块内创建）"""
    def __init__(self, config: dict = None):
        self.config = config or _load_config()
        self.endpoints = self.config.get("endpoints", "localhost:8081")
        self.namespace = self.config.get("namespace", "lihong")

    def topic(self, name: str) -> str:
        return f"{self.namespace}_{name}"


_mgr: RocketMQClientManager = None


def get_rocketmq_config() -> RocketMQClientManager:
    global _mgr
    if _mgr is None:
        _mgr = RocketMQClientManager()
    return _mgr
