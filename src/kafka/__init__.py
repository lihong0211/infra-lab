# src/kafka/__init__.py
"""
Kafka 模块 - 统一导出
"""
from .client import get_kafka_producer, get_kafka_consumer, KafkaClientManager
from .basic_usage import KafkaBasicUsage, run_basic_demo
from .advanced_usage import KafkaAdvancedUsage, run_advanced_demo
from .ha import run_ha_demo

__all__ = [
    "get_kafka_producer",
    "get_kafka_consumer",
    "KafkaClientManager",
    "KafkaBasicUsage",
    "run_basic_demo",
    "KafkaAdvancedUsage",
    "run_advanced_demo",
    "run_ha_demo",
]
