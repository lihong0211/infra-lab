# src/redis/ha/sentinel.py
"""
Redis 哨兵模式演示
提供单次可执行、可计时的入口，便于压测与负载测试。
"""
import os
import time
import logging
from typing import Optional, Tuple

logger = logging.getLogger(__name__)

try:
    from redis.sentinel import Sentinel
    SENTINEL_AVAILABLE = True
except ImportError:
    SENTINEL_AVAILABLE = False


def _load_sentinel_config() -> Optional[dict]:
    """从配置加载哨兵参数"""
    try:
        import yaml
        base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
        config_path = os.path.join(base_dir, "config", "redis_config.yaml")
        with open(config_path, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f)
        return cfg.get("redis", {}).get("sentinel")
    except Exception as e:
        logger.debug(f"未找到哨兵配置: {e}")
        return None


def get_sentinel_client():
    """
    获取 Redis 客户端：优先哨兵，否则回退到单机。
    返回 (client, is_sentinel: bool)
    """
    sentinel_cfg = _load_sentinel_config()
    if SENTINEL_AVAILABLE and sentinel_cfg:
        sentinels = sentinel_cfg.get("sentinels", [])
        service_name = sentinel_cfg.get("service_name", "mymaster")
        if sentinels:
            try:
                sentinel = Sentinel(
                    [(h, p) for h, p in sentinels],
                    socket_timeout=sentinel_cfg.get("socket_timeout", 5),
                )
                master = sentinel.master_for(service_name)
                master.ping()
                return master, True
            except Exception as e:
                logger.warning(f"哨兵连接失败，回退单机: {e}")

    # 回退到单机
    from ..client import get_redis
    return get_redis(), False


def run_sentinel_demo() -> dict:
    """
    运行哨兵/高可用演示（可压测入口）。
    无交互、单次执行，返回耗时与状态，便于脚本调用和计时。
    """
    start = time.perf_counter()
    result = {"success": False, "is_sentinel": False, "latency_ms": 0, "error": None}

    try:
        client, is_sentinel = get_sentinel_client()
        result["is_sentinel"] = is_sentinel

        # 简单读写验证
        key = "ha:demo:ping"
        client.set(key, "ok", ex=60)
        val = client.get(key)
        client.delete(key)

        elapsed = (time.perf_counter() - start) * 1000
        result["success"] = val in (b"ok", "ok")
        result["latency_ms"] = round(elapsed, 2)
        return result
    except Exception as e:
        result["error"] = str(e)
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
        return result


def main():
    """CLI 入口"""
    print("Redis 高可用（哨兵）演示")
    print("=" * 50)
    r = run_sentinel_demo()
    if r["success"]:
        mode = "哨兵模式" if r["is_sentinel"] else "单机模式（哨兵未配置）"
        print(f"✓ 连接成功 [{mode}]")
        print(f"  耗时: {r['latency_ms']} ms")
    else:
        print(f"✗ 失败: {r.get('error', 'unknown')}")
        print(f"  耗时: {r['latency_ms']} ms")


if __name__ == "__main__":
    main()
