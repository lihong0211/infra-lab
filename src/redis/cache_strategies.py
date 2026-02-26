# src/redis/cache_strategies.py
"""
缓存策略实现
"""
import hashlib
import pickle
import logging
from functools import wraps
from typing import Any, Callable

logger = logging.getLogger(__name__)


class CacheStrategies:
    """高级缓存策略实现"""

    def __init__(self, redis_client):
        self.redis = redis_client
        self.config = {
            "default_ttl": 3600,
            "bloom_filter_size": 1000000,
            "bloom_filter_error_rate": 0.01,
        }

    def generate_key(self, prefix: str, *args, **kwargs) -> str:
        """生成缓存键"""
        key_data = f"{prefix}:{args}:{kwargs}"
        return f"{prefix}:{hashlib.md5(key_data.encode()).hexdigest()}"

    def cache_with_ttl(self, ttl: int = 3600):
        """带TTL的缓存装饰器"""
        def decorator(func: Callable):
            @wraps(func)
            def wrapper(*args, **kwargs):
                cache_key = self.generate_key(
                    f"{func.__module__}:{func.__name__}", *args, **kwargs
                )
                cached = self.redis.get(cache_key)
                if cached is not None:
                    try:
                        cached_bytes = cached.encode("latin1") if isinstance(cached, str) else cached
                        return pickle.loads(cached_bytes)
                    except Exception as e:
                        logger.warning(f"缓存反序列化失败: {e}")
                        try:
                            self.redis.delete(cache_key)
                        except Exception:
                            pass
                result = func(*args, **kwargs)
                try:
                    self.redis.setex(cache_key, ttl, pickle.dumps(result))
                except Exception as e:
                    logger.warning(f"缓存序列化失败: {e}")
                return result
            return wrapper
        return decorator

    def write_through_cache(
        self, key: str, value: Any, db_write_func: Callable, ttl: int = 3600
    ):
        """写穿缓存策略"""
        db_write_func(value)
        try:
            self.redis.setex(key, ttl, pickle.dumps(value))
        except Exception as e:
            logger.warning(f"写穿缓存失败: {e}")

    def write_back_cache(
        self, key: str, value: Any, update_func: Callable, ttl: int = 3600
    ):
        """写回缓存策略"""
        try:
            self.redis.setex(key, ttl, pickle.dumps(value))
        except Exception as e:
            logger.warning(f"写回缓存失败: {e}")

    def cache_aside_pattern(
        self, key: str, fetch_func: Callable, ttl: int = 3600
    ) -> Any:
        """Cache-Aside 模式"""
        cached = self.redis.get(key)
        if cached is not None:
            try:
                cached_bytes = cached.encode("latin1") if isinstance(cached, str) else cached
                return pickle.loads(cached_bytes)
            except Exception as e:
                logger.warning(f"缓存反序列化失败: {e}")
                try:
                    self.redis.delete(key)
                except Exception:
                    pass
        result = fetch_func()
        if result is not None:
            try:
                self.redis.setex(key, ttl, pickle.dumps(result))
            except Exception as e:
                logger.warning(f"缓存更新失败: {e}")
        return result

    def multi_get_pattern(self, keys: list, fetch_missing_func: Callable) -> dict:
        """批量获取模式"""
        cached_values = self.redis.mget(keys)
        results = {}
        missing_keys = []
        for key, value in zip(keys, cached_values):
            if value is not None:
                try:
                    value_bytes = value.encode("latin1") if isinstance(value, str) else value
                    results[key] = pickle.loads(value_bytes)
                except Exception as e:
                    logger.warning(f"缓存反序列化失败: {e}")
                    missing_keys.append(key)
                    try:
                        self.redis.delete(key)
                    except Exception:
                        pass
            else:
                missing_keys.append(key)
        if missing_keys:
            missing_data = fetch_missing_func(missing_keys)
            pipeline = self.redis.pipeline()
            for key, value in missing_data.items():
                results[key] = value
                try:
                    pipeline.setex(key, 3600, pickle.dumps(value))
                except Exception as e:
                    logger.warning(f"缓存更新失败: {e}")
            pipeline.execute()
        return results

    def cache_invalidation(self, pattern: str):
        """缓存失效模式"""
        keys = self.redis.keys(pattern)
        if keys:
            self.redis.delete(*keys)
            logger.info(f"已失效缓存: {pattern}, 共{len(keys)}个键")
