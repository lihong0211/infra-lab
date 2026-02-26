# src/redis/client.py
"""
Redis 连接和配置
"""
import os
import time
import yaml
import redis
from redis import ConnectionPool
import logging
from typing import Callable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class RedisPerformanceClient:
    """高性能 Redis 客户端"""

    def __init__(self, config_path: str = None):
        if config_path is None:
            # 项目根目录：src/redis/client.py -> 两级上级
            base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
            config_path = os.path.join(base_dir, "config", "redis_config.yaml")
        self.config = self._load_config(config_path)
        self.connection_pool = None
        self.cluster_client = None
        self._init_client()

    def _load_config(self, config_path: str) -> dict:
        """加载配置文件"""
        try:
            with open(config_path, "r", encoding="utf-8") as f:
                return yaml.safe_load(f)
        except FileNotFoundError:
            logger.warning(f"配置文件未找到: {config_path}，使用默认配置")
            return {
                "redis": {
                    "host": "localhost",
                    "port": 6379,
                    "db": 0,
                    "password": None,
                    "max_connections": 20,
                    "socket_timeout": 5,
                    "retry_on_timeout": True,
                    "health_check_interval": 30,
                }
            }

    def _init_client(self):
        """初始化 Redis 客户端，支持集群和单机模式"""
        redis_config = self.config["redis"]
        self.connection_pool = ConnectionPool(
            host=redis_config["host"],
            port=redis_config["port"],
            db=redis_config["db"],
            password=redis_config["password"],
            max_connections=redis_config["max_connections"],
            socket_timeout=redis_config["socket_timeout"],
            retry_on_timeout=redis_config["retry_on_timeout"],
            health_check_interval=redis_config["health_check_interval"],
            decode_responses=False,
        )
        self.client = redis.Redis(connection_pool=self.connection_pool)
        try:
            self.client.ping()
            logger.info("Redis 连接成功")
        except redis.ConnectionError as e:
            logger.error(f"Redis 连接失败: {e}")
            raise

    def get_client(self) -> redis.Redis:
        """获取 Redis 客户端"""
        return self.client

    def pipeline_execute(self, commands: list) -> list:
        """使用流水线批量执行命令"""
        with self.client.pipeline() as pipe:
            for cmd in commands:
                func = getattr(pipe, cmd["method"])
                args = cmd.get("args", [])
                kwargs = cmd.get("kwargs", {})
                func(*args, **kwargs)
            return pipe.execute()

    def measure_latency(self, operation: Callable, *args, **kwargs) -> dict:
        """测量操作延迟"""
        start_time = time.perf_counter()
        result = operation(*args, **kwargs)
        end_time = time.perf_counter()
        return {
            "result": result,
            "latency_ms": (end_time - start_time) * 1000,
            "operation": operation.__name__,
        }

    def close(self):
        """关闭连接"""
        if self.connection_pool:
            self.connection_pool.disconnect()
            logger.info("Redis 连接已关闭")


_redis_client = None


def get_redis() -> redis.Redis:
    """获取 Redis 客户端（单例）"""
    global _redis_client
    if _redis_client is None:
        _redis_client = RedisPerformanceClient()
    return _redis_client.get_client()
