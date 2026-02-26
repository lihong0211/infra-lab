# src/elasticsearch/basic_usage.py
"""
Elasticsearch 基础用法
- 索引与文档 CRUD
- 基础搜索（match、term、range）
- 聚合（aggregations）
"""
import time
import logging
from typing import Dict, List, Any, Optional

from .client import get_es_client, ElasticsearchClient

logger = logging.getLogger(__name__)


class ESBasicUsage:
    """Elasticsearch 基础操作演示"""

    def __init__(self, client: ElasticsearchClient = None):
        self.es_client = client or get_es_client()
        self.es = self.es_client.get_client()
        self.prefix = self.es_client.index_prefix

    def _idx(self, name: str) -> str:
        return f"{self.prefix}-{name}"

    # ==================== 1. 索引管理 ====================

    def create_index(self, index_suffix: str, mappings: Dict, settings: Dict = None) -> bool:
        """创建索引（含 mappings 和 settings）"""
        index = self._idx(index_suffix)
        if self.es.indices.exists(index=index):
            logger.info(f"索引已存在: {index}")
            return False

        body = {"mappings": mappings}
        if settings:
            body["settings"] = settings

        self.es.indices.create(index=index, body=body)
        logger.info(f"索引已创建: {index}")
        return True

    def delete_index(self, index_suffix: str):
        """删除索引"""
        index = self._idx(index_suffix)
        if self.es.indices.exists(index=index):
            self.es.indices.delete(index=index)
            logger.info(f"索引已删除: {index}")

    # ==================== 2. 文档 CRUD ====================

    def index_document(self, index_suffix: str, doc_id: str, doc: Dict) -> Dict:
        """创建/替换文档"""
        index = self._idx(index_suffix)
        return self.es.index(index=index, id=doc_id, document=doc)

    def get_document(self, index_suffix: str, doc_id: str) -> Optional[Dict]:
        """获取文档"""
        index = self._idx(index_suffix)
        try:
            resp = self.es.get(index=index, id=doc_id)
            return resp["_source"]
        except Exception:
            return None

    def update_document(self, index_suffix: str, doc_id: str, partial_doc: Dict):
        """局部更新文档"""
        index = self._idx(index_suffix)
        return self.es.update(index=index, id=doc_id, doc=partial_doc)

    def delete_document(self, index_suffix: str, doc_id: str):
        """删除文档"""
        index = self._idx(index_suffix)
        return self.es.delete(index=index, id=doc_id, ignore=[404])

    def bulk_index(self, index_suffix: str, docs: List[Dict]) -> Dict:
        """批量写入文档"""
        from elasticsearch.helpers import bulk
        index = self._idx(index_suffix)
        actions = [
            {"_index": index, "_id": doc.get("id"), "_source": doc}
            for doc in docs
        ]
        success, errors = bulk(self.es, actions, refresh=True)
        return {"success": success, "errors": len(errors) if errors else 0}

    # ==================== 3. 基础搜索 ====================

    def search_match(self, index_suffix: str, field: str, query: str, size: int = 10) -> List[Dict]:
        """全文匹配搜索"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            query={"match": {field: query}},
            size=size,
        )
        return [{"id": hit["_id"], "score": hit["_score"], **hit["_source"]}
                for hit in resp["hits"]["hits"]]

    def search_term(self, index_suffix: str, field: str, value: Any, size: int = 10) -> List[Dict]:
        """精确匹配搜索（keyword 字段）"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            query={"term": {field: value}},
            size=size,
        )
        return [{"id": hit["_id"], **hit["_source"]}
                for hit in resp["hits"]["hits"]]

    def search_range(
        self, index_suffix: str, field: str,
        gte=None, lte=None, size: int = 10
    ) -> List[Dict]:
        """范围查询"""
        index = self._idx(index_suffix)
        range_filter: Dict[str, Any] = {}
        if gte is not None:
            range_filter["gte"] = gte
        if lte is not None:
            range_filter["lte"] = lte
        resp = self.es.search(
            index=index,
            query={"range": {field: range_filter}},
            size=size,
        )
        return [{"id": hit["_id"], **hit["_source"]}
                for hit in resp["hits"]["hits"]]

    def search_multi_match(
        self, index_suffix: str, fields: List[str], query: str, size: int = 10
    ) -> List[Dict]:
        """多字段匹配"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            query={"multi_match": {"query": query, "fields": fields}},
            size=size,
        )
        return [{"id": hit["_id"], "score": hit["_score"], **hit["_source"]}
                for hit in resp["hits"]["hits"]]

    # ==================== 4. 聚合 ====================

    def aggregate_terms(self, index_suffix: str, field: str, size: int = 10) -> List[Dict]:
        """词条聚合（类似 GROUP BY + COUNT）"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            size=0,
            aggs={"by_field": {"terms": {"field": field, "size": size}}},
        )
        return [
            {"key": b["key"], "count": b["doc_count"]}
            for b in resp["aggregations"]["by_field"]["buckets"]
        ]

    def aggregate_avg(self, index_suffix: str, field: str) -> Optional[float]:
        """平均值聚合"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            size=0,
            aggs={"avg_val": {"avg": {"field": field}}},
        )
        return resp["aggregations"]["avg_val"]["value"]

    def aggregate_date_histogram(
        self, index_suffix: str, date_field: str, calendar_interval: str = "day"
    ) -> List[Dict]:
        """时间维度聚合（趋势统计）"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            size=0,
            aggs={
                "by_date": {
                    "date_histogram": {
                        "field": date_field,
                        "calendar_interval": calendar_interval,
                    }
                }
            },
        )
        return [
            {"date": b["key_as_string"], "count": b["doc_count"]}
            for b in resp["aggregations"]["by_date"]["buckets"]
        ]


def run_basic_demo() -> Dict:
    """
    ES 基础用法演示（可压测入口）
    返回操作耗时与结果统计。
    """
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        es = ESBasicUsage()
        INDEX = "articles"

        # 1. 创建索引
        es.delete_index(INDEX)
        es.create_index(
            INDEX,
            mappings={
                "properties": {
                    "title": {"type": "text", "analyzer": "standard"},
                    "content": {"type": "text"},
                    "category": {"type": "keyword"},
                    "price": {"type": "float"},
                    "created_at": {"type": "date"},
                    "tags": {"type": "keyword"},
                }
            },
            settings={"number_of_shards": 1, "number_of_replicas": 0},
        )
        result["steps"].append("✓ 创建索引")

        # 2. 批量写入文档
        docs = [
            {"id": f"doc_{i}", "title": f"Redis 实战 {i}", "content": f"Redis 高性能缓存详解第{i}章",
             "category": "database", "price": float(i * 10 + 29.9),
             "created_at": f"2026-01-{i + 1:02d}", "tags": ["redis", "cache"]},
            {"id": f"doc_{i + 100}", "title": f"Kafka 消息队列 {i}", "content": f"Kafka 分布式消息系统第{i}章",
             "category": "middleware", "price": float(i * 5 + 49.9),
             "created_at": f"2026-02-{i + 1:02d}", "tags": ["kafka", "mq"]},
        ]
        for d in docs[:4]:
            bulk_result = es.bulk_index(INDEX, docs[:4])
            break
        result["steps"].append(f"✓ 批量写入 {len(docs[:4])} 篇文章")

        # 3. CRUD
        new_doc = {
            "id": "doc_999",
            "title": "Elasticsearch 入门",
            "content": "Elasticsearch 全文搜索与聚合",
            "category": "database",
            "price": 59.9,
            "created_at": "2026-02-26",
            "tags": ["elasticsearch", "search"],
        }
        es.index_document(INDEX, "doc_999", new_doc)
        fetched = es.get_document(INDEX, "doc_999")
        es.update_document(INDEX, "doc_999", {"price": 69.9})
        result["steps"].append(f"✓ 单文档 CRUD: 标题={fetched.get('title') if fetched else 'None'}")

        # 4. 搜索
        hits = es.search_match(INDEX, "title", "Redis", size=5)
        result["steps"].append(f"✓ 全文搜索 'Redis': {len(hits)} 条")

        cat_hits = es.search_term(INDEX, "category", "database", size=5)
        result["steps"].append(f"✓ 精确查询 category=database: {len(cat_hits)} 条")

        # 5. 聚合
        agg = es.aggregate_terms(INDEX, "category", size=5)
        result["steps"].append(f"✓ 词条聚合: {agg}")

        result["error"] = None
    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ ES 未启动，请参考 docker/elasticsearch/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    import json
    r = run_basic_demo()
    for step in r.get("steps", []):
        print(step)
    if r.get("error"):
        print(f"✗ 错误: {r['error']}")
    print(f"总耗时: {r['latency_ms']} ms")
