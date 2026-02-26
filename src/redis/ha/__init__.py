# src/redis/ha/__init__.py
"""
Redis 高可用模块（哨兵、主从等）
"""
from .sentinel import run_sentinel_demo, get_sentinel_client

__all__ = ["run_sentinel_demo", "get_sentinel_client"]
