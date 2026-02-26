# src/kafka/ha/__init__.py
"""
Kafka 高可用模块
"""
from .cluster import run_ha_demo, KafkaHADemo

__all__ = ["run_ha_demo", "KafkaHADemo"]
