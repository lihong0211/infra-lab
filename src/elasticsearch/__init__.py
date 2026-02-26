# src/elasticsearch/__init__.py
"""
Elasticsearch 模块 - 统一导出
"""
from .client import get_es_client, ElasticsearchClient
from .basic_usage import ESBasicUsage, run_basic_demo
from .advanced_usage import ESAdvancedUsage, run_advanced_demo
from .ha import run_ha_demo

__all__ = [
    "get_es_client",
    "ElasticsearchClient",
    "ESBasicUsage",
    "run_basic_demo",
    "ESAdvancedUsage",
    "run_advanced_demo",
    "run_ha_demo",
]
