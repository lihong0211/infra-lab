# src/elasticsearch/ha/cluster.py
"""
Elasticsearch 高可用演示
- 集群健康检查
- 副本与分片状态
- 节点信息
- 故障感知（连接超时/异常处理）

架构说明：
  生产 ES 集群通常为 3+ 节点（1 master + 2 data 或 dedicated roles）。
  本模块演示集群状态查询与健康监控接口，可配合 docker/ 目录的 docker-compose 运行多节点拓扑。
"""
import time
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)

try:
    from elasticsearch import Elasticsearch
    ES_AVAILABLE = True
except ImportError:
    ES_AVAILABLE = False


def _get_client() -> "Elasticsearch":
    from ..client import get_es_client
    return get_es_client().get_client()


class ESClusterHA:
    """Elasticsearch 集群高可用操作"""

    def __init__(self):
        self.es = _get_client()

    def cluster_health(self) -> Dict:
        """获取集群健康状态"""
        resp = self.es.cluster.health(wait_for_status="yellow", timeout="5s")
        return {
            "cluster_name": resp.get("cluster_name"),
            "status": resp.get("status"),           # green / yellow / red
            "number_of_nodes": resp.get("number_of_nodes"),
            "number_of_data_nodes": resp.get("number_of_data_nodes"),
            "active_shards": resp.get("active_shards"),
            "relocating_shards": resp.get("relocating_shards"),
            "initializing_shards": resp.get("initializing_shards"),
            "unassigned_shards": resp.get("unassigned_shards"),
        }

    def cluster_stats(self) -> Dict:
        """集群统计信息"""
        stats = self.es.cluster.stats()
        nodes = stats.get("nodes", {})
        indices = stats.get("indices", {})
        return {
            "node_count": nodes.get("count", {}).get("total"),
            "total_docs": indices.get("docs", {}).get("count"),
            "store_size_bytes": indices.get("store", {}).get("size_in_bytes"),
            "index_count": indices.get("count"),
        }

    def node_info(self) -> Dict:
        """获取节点信息"""
        resp = self.es.nodes.info()
        nodes = {}
        for node_id, info in resp.get("nodes", {}).items():
            nodes[info.get("name", node_id)] = {
                "version": info.get("version"),
                "roles": info.get("roles", []),
                "host": info.get("host"),
            }
        return nodes

    def index_shard_status(self, index_prefix: str) -> Dict:
        """查询索引分片分布"""
        try:
            resp = self.es.cat.shards(index=f"{index_prefix}*", format="json", h="index,shard,prirep,state,docs,store,node")
            return {"shards": list(resp)}
        except Exception as e:
            return {"shards": [], "error": str(e)}

    def test_write_read_latency(self, index: str = "ha-probe") -> Dict:
        """写读延迟探针（模拟故障恢复时的健康检查）"""
        from ..client import get_es_client
        prefix = get_es_client().index_prefix
        full_index = f"{prefix}-{index}"

        # 确保索引存在
        if not self.es.indices.exists(index=full_index):
            self.es.indices.create(
                index=full_index,
                mappings={"properties": {"ts": {"type": "date"}, "msg": {"type": "keyword"}}},
                settings={"number_of_shards": 1, "number_of_replicas": 0},
            )

        ts = time.perf_counter()
        doc_id = f"probe-{int(time.time())}"
        self.es.index(index=full_index, id=doc_id, document={"ts": int(time.time() * 1000), "msg": "ok"}, refresh=True)
        write_ms = (time.perf_counter() - ts) * 1000

        ts = time.perf_counter()
        resp = self.es.get(index=full_index, id=doc_id)
        read_ms = (time.perf_counter() - ts) * 1000

        self.es.delete(index=full_index, id=doc_id)
        return {"write_ms": round(write_ms, 2), "read_ms": round(read_ms, 2), "ok": resp["found"]}


def run_ha_demo() -> Dict:
    """
    ES 高可用演示（可压测入口）
    无交互，返回集群状态与读写探针延迟。
    """
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        ha = ESClusterHA()

        # 1. 集群健康
        health = ha.cluster_health()
        result["cluster_health"] = health
        result["steps"].append(
            f"✓ 集群状态: {health['status']}，节点数: {health['number_of_nodes']}"
        )

        # 2. 集群统计
        stats = ha.cluster_stats()
        result["cluster_stats"] = stats
        result["steps"].append(
            f"✓ 集群统计: 索引数={stats['index_count']}，文档数={stats['total_docs']}"
        )

        # 3. 节点信息
        nodes = ha.node_info()
        result["nodes"] = nodes
        result["steps"].append(f"✓ 节点信息: {list(nodes.keys())}")

        # 4. 写读探针（故障恢复检测）
        probe = ha.test_write_read_latency()
        result["probe"] = probe
        result["steps"].append(
            f"✓ 写读探针: write={probe['write_ms']}ms, read={probe['read_ms']}ms"
        )

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append(
            "⚠ ES 未启动或集群配置不可达，请参考 docker/elasticsearch/docker-compose.yml 启动"
        )
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_ha_demo()
    for step in r.get("steps", []):
        print(step)
    if r.get("error"):
        print(f"✗ 错误: {r['error']}")
    print(f"总耗时: {r['latency_ms']} ms")
