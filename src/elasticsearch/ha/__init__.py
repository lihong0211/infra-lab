# src/elasticsearch/ha/__init__.py
"""
Elasticsearch 高可用模块
"""
from .cluster import run_ha_demo, ESClusterHA

__all__ = ["run_ha_demo", "ESClusterHA"]
