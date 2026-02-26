# src/elasticsearch/advanced_usage.py
"""
Elasticsearch 特色用法
- 自定义分析器与中文分词
- Bool 复合查询
- Highlight 高亮
- Scroll / Search After 深翻页
- Function Score 打分调优
- 管道聚合（Pipeline Aggregation）
"""
import time
import logging
from typing import Dict, List, Any, Optional

from .client import get_es_client, ElasticsearchClient

logger = logging.getLogger(__name__)


class ESAdvancedUsage:
    """Elasticsearch 特色用法演示"""

    def __init__(self, client: ElasticsearchClient = None):
        self.es_client = client or get_es_client()
        self.es = self.es_client.get_client()
        self.prefix = self.es_client.index_prefix

    def _idx(self, name: str) -> str:
        return f"{self.prefix}-{name}"

    # ==================== 1. 自定义分析器 ====================

    def create_index_with_analyzer(self, index_suffix: str):
        """创建带自定义分析器的索引（IK 分词器需单独安装）"""
        index = self._idx(index_suffix)
        if self.es.indices.exists(index=index):
            self.es.indices.delete(index=index)

        # IK 分词器需安装插件；此处提供配置，若未安装则回退到 standard
        mappings = {
            "properties": {
                "title": {"type": "text", "analyzer": "standard", "search_analyzer": "standard"},
                "content": {"type": "text", "analyzer": "standard"},
                "keyword_field": {"type": "keyword"},
                "score": {"type": "float"},
                "publish_time": {"type": "date"},
                "category": {"type": "keyword"},
            }
        }
        settings = {
            "number_of_shards": 1,
            "number_of_replicas": 0,
            "analysis": {
                "analyzer": {
                    "custom_analyzer": {
                        "type": "custom",
                        "tokenizer": "standard",
                        "filter": ["lowercase", "stop", "snowball"],
                    }
                }
            },
        }
        self.es.indices.create(index=index, mappings=mappings, settings=settings)
        logger.info(f"带自定义分析器的索引已创建: {index}")

    # ==================== 2. Bool 复合查询 ====================

    def bool_query(
        self,
        index_suffix: str,
        must: List[Dict] = None,
        should: List[Dict] = None,
        must_not: List[Dict] = None,
        filter_: List[Dict] = None,
        size: int = 10,
    ) -> List[Dict]:
        """Bool 复合查询：组合 must/should/must_not/filter"""
        index = self._idx(index_suffix)
        bool_clause: Dict[str, Any] = {}
        if must:
            bool_clause["must"] = must
        if should:
            bool_clause["should"] = should
            bool_clause["minimum_should_match"] = 1
        if must_not:
            bool_clause["must_not"] = must_not
        if filter_:
            bool_clause["filter"] = filter_

        resp = self.es.search(
            index=index,
            query={"bool": bool_clause},
            size=size,
        )
        return [{"id": hit["_id"], "score": hit["_score"], **hit["_source"]}
                for hit in resp["hits"]["hits"]]

    # ==================== 3. 高亮 ====================

    def search_with_highlight(
        self, index_suffix: str, field: str, query: str, size: int = 10
    ) -> List[Dict]:
        """搜索结果高亮"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            query={"match": {field: query}},
            highlight={
                "fields": {field: {}},
                "pre_tags": ["<em>"],
                "post_tags": ["</em>"],
            },
            size=size,
        )
        results = []
        for hit in resp["hits"]["hits"]:
            item = {"id": hit["_id"], "score": hit["_score"], **hit["_source"]}
            if "highlight" in hit:
                item["highlight"] = hit["highlight"]
            results.append(item)
        return results

    # ==================== 4. Function Score（打分调优）====================

    def function_score_query(
        self, index_suffix: str, query: str, boost_field: str, size: int = 10
    ) -> List[Dict]:
        """Function Score：按字段值提升相关性得分"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            query={
                "function_score": {
                    "query": {"match": {"title": query}},
                    "functions": [
                        {
                            "field_value_factor": {
                                "field": boost_field,
                                "factor": 1.2,
                                "modifier": "log1p",
                                "missing": 1,
                            }
                        }
                    ],
                    "boost_mode": "multiply",
                }
            },
            size=size,
        )
        return [{"id": hit["_id"], "score": hit["_score"], **hit["_source"]}
                for hit in resp["hits"]["hits"]]

    # ==================== 5. Search After 深翻页 ====================

    def search_after(
        self, index_suffix: str, query: str, sort_field: str,
        sort_order: str = "desc", page_size: int = 5, search_after_value=None
    ) -> Dict:
        """Search After 深翻页（适合大数据量分页）"""
        index = self._idx(index_suffix)
        body: Dict[str, Any] = {
            "query": {"match_all": {}},
            "sort": [{sort_field: sort_order}, {"_id": "asc"}],
            "size": page_size,
        }
        if search_after_value is not None:
            body["search_after"] = search_after_value

        resp = self.es.search(index=index, **body)
        hits = resp["hits"]["hits"]
        last_sort = hits[-1]["sort"] if hits else None
        return {
            "hits": [{"id": h["_id"], **h["_source"]} for h in hits],
            "next_search_after": last_sort,
            "total": resp["hits"]["total"]["value"],
        }

    # ==================== 6. 管道聚合 ====================

    def pipeline_aggregation_demo(self, index_suffix: str) -> Dict:
        """管道聚合：按月分桶后统计平均分，再取最大平均分"""
        index = self._idx(index_suffix)
        resp = self.es.search(
            index=index,
            size=0,
            aggs={
                "by_category": {
                    "terms": {"field": "category", "size": 10},
                    "aggs": {
                        "avg_score": {"avg": {"field": "score"}},
                    },
                },
                "max_avg_score": {
                    "max_bucket": {"buckets_path": "by_category>avg_score"}
                },
            },
        )
        categories = [
            {
                "category": b["key"],
                "avg_score": b["avg_score"]["value"],
                "count": b["doc_count"],
            }
            for b in resp["aggregations"]["by_category"]["buckets"]
        ]
        max_avg = resp["aggregations"]["max_avg_score"]
        return {"categories": categories, "max_avg_score": max_avg}


def run_advanced_demo() -> Dict:
    """
    ES 特色用法演示（可压测入口）
    返回操作耗时与结果摘要。
    """
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        basic_mod = __import__(
            "src.elasticsearch.basic_usage", fromlist=["ESBasicUsage"]
        )
        from .basic_usage import ESBasicUsage

        es_adv = ESAdvancedUsage()
        es_basic = ESBasicUsage(es_adv.es_client)
        INDEX = "adv-articles"

        # 创建索引
        es_adv.create_index_with_analyzer(INDEX)
        result["steps"].append("✓ 创建自定义分析器索引")

        # 写入数据
        docs = [
            {"id": f"a{i}", "title": f"Elasticsearch 搜索优化第{i}章", "content": f"详细讲解 ES 性能调优与索引设计",
             "category": "search" if i % 2 == 0 else "database", "score": float(i * 15 + 60),
             "publish_time": f"2026-01-{(i % 28) + 1:02d}"}
            for i in range(1, 11)
        ]
        es_basic.bulk_index(INDEX, docs)
        result["steps"].append(f"✓ 写入 {len(docs)} 篇文章")

        # Bool 查询
        bool_hits = es_adv.bool_query(
            INDEX,
            must=[{"match": {"content": "ES"}}],
            filter_=[{"term": {"category": "search"}}],
            size=5,
        )
        result["steps"].append(f"✓ Bool 查询: {len(bool_hits)} 条")

        # 高亮
        hl_hits = es_adv.search_with_highlight(INDEX, "title", "Elasticsearch", size=3)
        sample_hl = hl_hits[0].get("highlight") if hl_hits else None
        result["steps"].append(f"✓ 高亮搜索: {len(hl_hits)} 条，示例高亮={sample_hl}")

        # Function Score
        fs_hits = es_adv.function_score_query(INDEX, "Elasticsearch", "score", size=3)
        result["steps"].append(f"✓ Function Score 排序: top 得分={fs_hits[0]['score']:.2f}" if fs_hits else "✓ Function Score: 无结果")

        # Search After 翻页
        page1 = es_adv.search_after(INDEX, "", "score", sort_order="desc", page_size=3)
        result["steps"].append(f"✓ Search After 第1页: {len(page1['hits'])} 条，total={page1['total']}")
        if page1["next_search_after"]:
            page2 = es_adv.search_after(INDEX, "", "score", sort_order="desc",
                                         page_size=3, search_after_value=page1["next_search_after"])
            result["steps"].append(f"✓ Search After 第2页: {len(page2['hits'])} 条")

        # 管道聚合
        agg = es_adv.pipeline_aggregation_demo(INDEX)
        result["steps"].append(f"✓ 管道聚合: {len(agg['categories'])} 个类别，最高平均分={agg['max_avg_score']}")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ ES 未启动，请参考 docker/elasticsearch/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_advanced_demo()
    for step in r.get("steps", []):
        print(step)
    if r.get("error"):
        print(f"✗ 错误: {r['error']}")
    print(f"总耗时: {r['latency_ms']} ms")
