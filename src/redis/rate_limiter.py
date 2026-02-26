# src/redis/rate_limiter.py
"""
速率限制器
"""
import time
import logging
from enum import Enum

from .lua_scripts import LuaScriptsManager

logger = logging.getLogger(__name__)


class RateLimitAlgorithm(Enum):
    TOKEN_BUCKET = "token_bucket"
    LEAKY_BUCKET = "leaky_bucket"
    SLIDING_WINDOW = "sliding_window"
    FIXED_WINDOW = "fixed_window"


class RateLimiter:
    """多算法速率限制器"""

    def __init__(
        self,
        redis_client,
        algorithm: RateLimitAlgorithm = RateLimitAlgorithm.SLIDING_WINDOW,
    ):
        self.redis = redis_client
        self.algorithm = algorithm
        self.lua_manager = LuaScriptsManager(redis_client)

    def sliding_window_limit(self, key: str, limit: int, window: int) -> bool:
        """滑动窗口限流"""
        current_time = int(time.time() * 1000)
        window_key = f"rate_limit:{key}:{window}"
        lua_script = """
        local key = KEYS[1]
        local limit = tonumber(ARGV[1])
        local window = tonumber(ARGV[2])
        local current_time = tonumber(ARGV[3])
        local request_id = ARGV[4]
        redis.call('ZREMRANGEBYSCORE', key, 0, current_time - window)
        local current = redis.call('ZCARD', key)
        if current < limit then
            redis.call('ZADD', key, current_time, request_id)
            redis.call('EXPIRE', key, window / 1000)
            return 0
        else
            local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
            if #oldest > 0 then
                return tonumber(oldest[2])
            else
                return 1
            end
        end
        """
        request_id = f"{current_time}:{hash(key)}"
        script = self.redis.register_script(lua_script)
        result = script(keys=[window_key], args=[limit, window, current_time, request_id])
        if result == 0:
            return True
        elif isinstance(result, (int, float)) and result > 1:
            return False
        return False

    def token_bucket_limit(self, key: str, capacity: int, refill_rate: float) -> bool:
        """令牌桶限流"""
        bucket_key = f"token_bucket:{key}"
        current_time = time.time()
        lua_script = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local refill_rate = tonumber(ARGV[2])
        local current_time = tonumber(ARGV[3])
        local tokens_requested = tonumber(ARGV[4])
        local bucket = redis.call('HMGET', key, 'tokens', 'last_refill')
        local tokens = tonumber(bucket[1] or capacity)
        local last_refill = tonumber(bucket[2] or current_time)
        local time_passed = current_time - last_refill
        local tokens_to_add = math.floor(time_passed * refill_rate)
        tokens = math.min(capacity, tokens + tokens_to_add)
        if tokens >= tokens_requested then
            tokens = tokens - tokens_requested
            redis.call('HMSET', key, 'tokens', tokens, 'last_refill', current_time)
            redis.call('EXPIRE', key, math.ceil(capacity / refill_rate) * 2)
            return 0
        else
            return 1
        end
        """
        script = self.redis.register_script(lua_script)
        result = script(keys=[bucket_key], args=[capacity, refill_rate, current_time, 1])
        return result == 0

    def leaky_bucket_limit(self, key: str, capacity: int, leak_rate: float) -> bool:
        """漏桶限流"""
        bucket_key = f"leaky_bucket:{key}"
        current_time = time.time()
        lua_script = """
        local key = KEYS[1]
        local capacity = tonumber(ARGV[1])
        local leak_rate = tonumber(ARGV[2])
        local current_time = tonumber(ARGV[3])
        local bucket = redis.call('HMGET', key, 'water', 'last_leak')
        local water = tonumber(bucket[1] or 0)
        local last_leak = tonumber(bucket[2] or current_time)
        local time_passed = current_time - last_leak
        local leaked = math.floor(time_passed * leak_rate)
        water = math.max(0, water - leaked)
        if water < capacity then
            water = water + 1
            redis.call('HMSET', key, 'water', water, 'last_leak', current_time)
            redis.call('EXPIRE', key, math.ceil(capacity / leak_rate) * 2)
            return 0
        else
            return 1
        end
        """
        script = self.redis.register_script(lua_script)
        result = script(keys=[bucket_key], args=[capacity, leak_rate, current_time])
        return result == 0

    def limit(self, key: str, **kwargs) -> bool:
        """统一的限流接口"""
        if self.algorithm == RateLimitAlgorithm.SLIDING_WINDOW:
            return self.sliding_window_limit(
                key, kwargs.get("limit", 100), kwargs.get("window", 60000)
            )
        elif self.algorithm == RateLimitAlgorithm.TOKEN_BUCKET:
            return self.token_bucket_limit(
                key,
                kwargs.get("capacity", 100),
                kwargs.get("refill_rate", 10),
            )
        elif self.algorithm == RateLimitAlgorithm.LEAKY_BUCKET:
            return self.leaky_bucket_limit(
                key,
                kwargs.get("capacity", 100),
                kwargs.get("leak_rate", 10),
            )
        raise ValueError(f"不支持的算法: {self.algorithm}")
