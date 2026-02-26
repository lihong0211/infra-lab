# src/redis/data_structures.py
"""
Redis 数据结构操作
"""
import json
import zlib
import logging
from typing import Any, Dict, List, Set, Tuple

logger = logging.getLogger(__name__)


class RedisDataStructures:
    """Redis 各种数据结构的高级操作"""

    def __init__(self, redis_client):
        self.redis = redis_client

    def set_with_compression(self, key: str, value: Any, ttl: int = 3600):
        """压缩存储大字符串"""
        try:
            serialized = json.dumps(value).encode("utf-8")
            compressed = zlib.compress(serialized)
            self.redis.setex(key, ttl, compressed)
        except Exception as e:
            logger.error(f"压缩存储失败: {e}")

    def get_with_decompression(self, key: str) -> Any:
        """获取并解压缩数据"""
        try:
            compressed = self.redis.get(key)
            if compressed:
                if isinstance(compressed, str):
                    compressed_bytes = compressed.encode("latin1")
                else:
                    compressed_bytes = compressed
                decompressed = zlib.decompress(compressed_bytes)
                return json.loads(decompressed.decode("utf-8"))
        except Exception as e:
            logger.error(f"解压缩失败: {e}")
        return None

    def hash_bulk_operations(self, key: str, data: Dict, ttl: int = 3600):
        """哈希表批量操作"""
        pipeline = self.redis.pipeline()
        pipeline.hset(key, mapping=data)
        pipeline.expire(key, ttl)
        pipeline.execute()

    def hash_increment_fields(self, key: str, fields: Dict[str, int]):
        """原子递增哈希表多个字段"""
        pipeline = self.redis.pipeline()
        for field, increment in fields.items():
            pipeline.hincrby(key, field, increment)
        pipeline.execute()

    def capped_list_push(self, key: str, value: Any, max_length: int = 1000):
        """有容量限制的列表推送"""
        pipeline = self.redis.pipeline()
        pipeline.lpush(key, json.dumps(value))
        pipeline.ltrim(key, 0, max_length - 1)
        pipeline.execute()

    def set_operations_with_ttl(
        self, key: str, values: List, operation: str = "add", ttl: int = 3600
    ):
        """带TTL的集合操作"""
        pipeline = self.redis.pipeline()
        if operation == "add":
            pipeline.sadd(key, *values)
        elif operation == "remove":
            pipeline.srem(key, *values)
        pipeline.expire(key, ttl)
        pipeline.execute()

    def set_intersection_with_cache(
        self, keys: List[str], cache_key: str, ttl: int = 300
    ) -> Set:
        """带缓存的集合交集"""
        cached = self.redis.get(cache_key)
        if cached:
            try:
                if isinstance(cached, bytes):
                    cached = cached.decode("utf-8")
                return set(json.loads(cached))
            except Exception:
                pass
        result = self.redis.sinter(keys)
        if result:
            decoded_result = [
                item.decode("utf-8") if isinstance(item, bytes) else item
                for item in result
            ]
            self.redis.setex(cache_key, ttl, json.dumps(decoded_result))
        return result

    def sorted_set_ranking(
        self, key: str, member_scores: Dict[str, float], ttl: int = 3600
    ):
        """排行榜操作"""
        pipeline = self.redis.pipeline()
        for member, score in member_scores.items():
            pipeline.zadd(key, {member: score})
        pipeline.expire(key, ttl)
        pipeline.execute()

    def get_top_n_with_scores(
        self, key: str, n: int = 10, desc: bool = True
    ) -> List[Tuple]:
        """获取前N名带分数"""
        if desc:
            return self.redis.zrevrange(key, 0, n - 1, withscores=True)
        return self.redis.zrange(key, 0, n - 1, withscores=True)

    def hll_cardinality(self, keys: List[str]) -> Dict[str, int]:
        """基数统计"""
        return {k: self.redis.pfcount(k) for k in keys}

    def hll_merge_and_count(self, source_keys: List[str], dest_key: str) -> int:
        """合并多个 HLL 并计数"""
        self.redis.pfmerge(dest_key, *source_keys)
        return self.redis.pfcount(dest_key)

    def bitmap_daily_active_users(
        self, date_str: str, user_id: int, action: str = "login"
    ):
        """每日活跃用户统计"""
        key = f"daily_active:{date_str}:{action}"
        self.redis.setbit(key, user_id, 1)

    def get_daily_active_count(self, date_str: str, action: str = "login") -> int:
        """获取每日活跃用户数"""
        key = f"daily_active:{date_str}:{action}"
        return self.redis.bitcount(key)

    def add_geo_locations(self, key: str, locations: List[Tuple[str, float, float]]):
        """添加地理位置"""
        values: List = []
        for name, longitude, latitude in locations:
            values.extend([longitude, latitude, name])
        if values:
            self.redis.geoadd(key, values)

    def find_nearby_locations(
        self,
        key: str,
        longitude: float,
        latitude: float,
        radius: float = 10,
        unit: str = "km",
    ) -> List:
        """查找附近的位置"""
        return self.redis.georadius(
            key, longitude, latitude, radius, unit,
            withdist=True, withcoord=True, sort="ASC",
        )

    def stream_produce(self, stream_key: str, data: Dict, max_len: int = 10000):
        """生产流消息"""
        return self.redis.xadd(
            stream_key, data, maxlen=max_len, approximate=True
        )

    def stream_consume_group(
        self,
        stream_key: str,
        group_name: str,
        consumer_name: str,
        count: int = 10,
        block_ms: int = 5000,
    ):
        """消费组消费消息"""
        try:
            self.redis.xgroup_create(stream_key, group_name, id="0", mkstream=True)
        except Exception as e:
            logger.debug(f"消费组可能已存在: {e}")
        return self.redis.xreadgroup(
            groupname=group_name,
            consumername=consumer_name,
            streams={stream_key: ">"},
            count=count,
            block=block_ms,
        )

    def stream_ack_message(self, stream_key: str, group_name: str, message_id: str):
        """确认消息处理"""
        self.redis.xack(stream_key, group_name, message_id)
