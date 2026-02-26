# src/redis_utils.py
"""
Redis 工具函数 - 精简版
优先使用 Redis 客户端的 decode_responses=True，此模块仅处理特殊情况
"""
from typing import Any, Dict, List
import json
import pickle


def decode(value: Any, encoding: str = "utf-8", default: Any = None) -> Any:
    """
    解码 Redis 返回值

    Args:
        value: Redis 返回值（bytes/str/int/float/None）
        encoding: 解码编码，默认 utf-8
        default: 解码失败或 None 时的默认值

    Returns:
        解码后的值或默认值
    """
    if value is None:
        return default

    if isinstance(value, bytes):
        try:
            return value.decode(encoding)
        except UnicodeDecodeError:
            # 可能是序列化的二进制数据，返回原始 bytes
            return default if default is not None else value

    return value


def decode_hash(data: Dict, encoding: str = "utf-8") -> Dict[str, Any]:
    """解码 Redis hash，使用更高效的方式"""
    if not data:
        return {}

    result = {}
    for k, v in data.items():
        key = decode(k, encoding, k)
        val = decode(v, encoding, v)
        result[key] = val
    return result


def decode_list(lst: List, encoding: str = "utf-8") -> List[Any]:
    """解码 Redis list"""
    return [decode(item, encoding, item) for item in (lst or [])]


def deserialize(value: Any, format: str = "json") -> Any:
    """
    反序列化 Redis 存储的值

    Args:
        value: Redis 值
        format: json/pickle/binary，默认 json

    Returns:
        反序列化后的对象
    """
    if value is None:
        return None

    if isinstance(value, (str, int, float, bool)):
        return value

    if isinstance(value, bytes):
        try:
            if format == "json":
                return json.loads(value.decode("utf-8"))
            elif format == "pickle":
                return pickle.loads(value)
            elif format == "binary":
                return value
            else:
                return value.decode("utf-8")
        except Exception:
            return value

    return value
