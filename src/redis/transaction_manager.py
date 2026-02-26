# src/redis/transaction_manager.py
"""
事务和流水线
"""
import logging
from contextlib import contextmanager
from typing import List, Dict, Any, Callable

logger = logging.getLogger(__name__)


class TransactionManager:
    """Redis 事务和流水线管理器"""

    def __init__(self, redis_client):
        self.redis = redis_client

    @contextmanager
    def transaction_pipeline(self, watch_keys: List[str] = None):
        """事务流水线上下文管理器"""
        pipe = self.redis.pipeline(transaction=True)
        try:
            if watch_keys:
                pipe.watch(*watch_keys)
            yield pipe
            pipe.execute()
        except Exception as e:
            if watch_keys:
                pipe.unwatch()
            logger.error(f"事务执行失败: {e}")
            raise

    def optimistic_lock_update(
        self, key: str, update_func: Callable, retries: int = 3
    ) -> bool:
        """乐观锁更新"""
        for attempt in range(retries):
            try:
                with self.transaction_pipeline(watch_keys=[key]) as pipe:
                    current_value = pipe.get(key)
                    new_value = update_func(current_value)
                    pipe.multi()
                    pipe.set(key, new_value)
                return True
            except Exception as e:
                logger.warning(f"乐观锁更新失败 (尝试 {attempt + 1}/{retries}): {e}")
                if attempt == retries - 1:
                    return False
        return False

    def batch_operations(self, operations: List[Dict]) -> List:
        """批量操作"""
        with self.redis.pipeline(transaction=False) as pipe:
            for op in operations:
                method = getattr(pipe, op["method"])
                args = op.get("args", [])
                kwargs = op.get("kwargs", {})
                method(*args, **kwargs)
            return pipe.execute()

    def atomic_counter(self, key: str, increment: int = 1, ttl: int = None) -> int:
        """原子计数器"""
        lua_script = """
        local current = redis.call('GET', KEYS[1])
        if current then
            current = tonumber(current)
        else
            current = 0
        end
        local new_value = current + ARGV[1]
        redis.call('SET', KEYS[1], new_value)
        if ARGV[2] ~= '' then
            redis.call('EXPIRE', KEYS[1], ARGV[2])
        end
        return new_value
        """
        ttl_arg = str(ttl) if ttl else ""
        return self.redis.eval(lua_script, 1, key, increment, ttl_arg)
