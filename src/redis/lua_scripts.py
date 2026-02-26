# src/redis/lua_scripts.py
"""
Lua 脚本
"""
import time
import logging

logger = logging.getLogger(__name__)


class LuaScriptsManager:
    """Lua 脚本管理器"""

    def __init__(self, redis_client):
        self.redis = redis_client
        self.scripts = {}
        self._load_scripts()

    def _load_scripts(self):
        """预加载 Lua 脚本"""
        self.scripts["rate_limiter"] = self.redis.register_script("""
            local key = KEYS[1]
            local limit = tonumber(ARGV[1])
            local window = tonumber(ARGV[2])
            local current_time = tonumber(ARGV[3])
            redis.call('ZREMRANGEBYSCORE', key, 0, current_time - window)
            local current_count = redis.call('ZCARD', key)
            if current_count < limit then
                redis.call('ZADD', key, current_time, current_time)
                redis.call('EXPIRE', key, window)
                return 0
            else
                return 1
            end
        """)
        self.scripts["inventory_dec"] = self.redis.register_script("""
            local inventory_key = KEYS[1]
            local order_key = KEYS[2]
            local product_id = ARGV[1]
            local quantity = tonumber(ARGV[2])
            local order_id = ARGV[3]
            local current_stock = redis.call('HGET', inventory_key, product_id)
            if not current_stock then
                return {-1, '产品不存在'}
            end
            current_stock = tonumber(current_stock)
            if current_stock < quantity then
                return {-2, '库存不足'}
            end
            redis.call('HINCRBY', inventory_key, product_id, -quantity)
            redis.call('HSET', order_key, order_id, product_id .. ':' .. quantity)
            return {current_stock - quantity, '成功'}
        """)
        self.scripts["hotspot_detector"] = self.redis.register_script("""
            local key = KEYS[1]
            local threshold = tonumber(ARGV[1])
            local window = tonumber(ARGV[2])
            local frequency = redis.call('GET', key .. ':freq')
            frequency = frequency and tonumber(frequency) or 0
            if frequency > threshold then
                redis.call('SETEX', key .. ':hot', window, '1')
                return {1, frequency}
            else
                return {0, frequency}
            end
        """)

    def execute_script(self, script_name: str, keys: list = None, args: list = None):
        """执行 Lua 脚本"""
        if script_name not in self.scripts:
            raise ValueError(f"脚本不存在: {script_name}")
        return self.scripts[script_name](keys=keys or [], args=args or [])

    def rate_limit(self, key: str, limit: int, window: int) -> bool:
        """速率限制"""
        current_time = int(time.time() * 1000)
        result = self.execute_script(
            "rate_limiter", keys=[key], args=[limit, window, current_time]
        )
        return result == 0

    def decrease_inventory(
        self,
        inventory_key: str,
        order_key: str,
        product_id: str,
        quantity: int,
        order_id: str,
    ) -> tuple:
        """原子扣减库存"""
        return self.execute_script(
            "inventory_dec",
            keys=[inventory_key, order_key],
            args=[product_id, quantity, order_id],
        )
