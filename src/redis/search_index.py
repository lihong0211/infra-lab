# src/redis/search_index.py
"""
简单搜索索引
"""
import time
import json
import re
import logging
from typing import List, Dict

logger = logging.getLogger(__name__)

try:
    import jieba

    jieba.initialize()
    JIEBA_AVAILABLE = True
except ImportError:
    JIEBA_AVAILABLE = False
    logger.warning("jieba 未安装，搜索功能将使用简单分词")


class SimpleSearchIndex:
    """基于 Redis 的简单搜索索引"""

    def __init__(self, redis_client):
        self.redis = redis_client
        if not JIEBA_AVAILABLE:
            logger.warning("使用简单分词模式")

    def _tokenize(self, text: str) -> List[str]:
        """分词"""
        if JIEBA_AVAILABLE:
            return list(jieba.cut_for_search(text))
        return re.findall(r"\w+", text.lower())

    def index_document(self, doc_id: str, content: str, metadata: Dict = None):
        """索引文档"""
        words = self._tokenize(content)
        pipeline = self.redis.pipeline()
        for word in words:
            if len(word) > 1:
                pipeline.sadd(f"index:{word}", doc_id)
        if metadata:
            doc_data = {
                "content": content[:500],
                "metadata": json.dumps(metadata, ensure_ascii=False),
                "timestamp": time.time(),
            }
            pipeline.hset(f"doc:{doc_id}", mapping=doc_data)
        pipeline.execute()

    def search(self, query: str, limit: int = 20, offset: int = 0) -> List[Dict]:
        """搜索"""
        words = self._tokenize(query)
        word_keys = [f"index:{word}" for word in words if len(word) > 1]
        if not word_keys:
            return []
        if len(word_keys) == 1:
            doc_ids = self.redis.smembers(word_keys[0])
        else:
            doc_ids = self.redis.sinter(word_keys)
        doc_ids = list(doc_ids)[offset : offset + limit]
        results = []
        pipeline = self.redis.pipeline()
        for doc_id in doc_ids:
            pipeline.hgetall(f"doc:{doc_id}")
        doc_data_list = pipeline.execute()
        for doc_id, doc_data in zip(doc_ids, doc_data_list):
            if doc_data:
                try:
                    metadata = json.loads(doc_data.get("metadata", "{}"))
                except Exception:
                    metadata = {}
                results.append(
                    {
                        "id": doc_id,
                        "content_preview": doc_data.get("content", ""),
                        "metadata": metadata,
                        "timestamp": doc_data.get("timestamp"),
                    }
                )
        return results

    def remove_document(self, doc_id: str):
        """移除文档索引"""
        doc_data = self.redis.hgetall(f"doc:{doc_id}")
        if not doc_data:
            return
        content = doc_data.get("content", "")
        words = self._tokenize(content)
        pipeline = self.redis.pipeline()
        for word in words:
            if len(word) > 1:
                pipeline.srem(f"index:{word}", doc_id)
        pipeline.delete(f"doc:{doc_id}")
        pipeline.execute()

    def autocomplete(self, prefix: str, limit: int = 10) -> List:
        """自动补全"""
        key = "autocomplete"
        self.redis.zincrby(key, 1, prefix.lower())
        pipeline = self.redis.pipeline()
        pipeline.zrevrangebyscore(key, "+inf", "-inf", 0, limit)
        pipeline.zremrangebyrank(key, 0, -limit - 1)
        results = pipeline.execute()[0]
        return results
