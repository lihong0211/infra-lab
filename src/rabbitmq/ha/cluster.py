# src/rabbitmq/ha/cluster.py
"""
RabbitMQ 高可用演示（Quorum Queues + 集群）
- 集群节点信息（Management API）
- Quorum Queue vs Classic Mirrored Queue
- 写读延迟探针
- 消费者故障恢复

架构说明：
  RabbitMQ 高可用：3+ 节点集群 + Quorum Queues（Raft 一致性，替代旧 Mirrored Queue）。
  配合 docker/rabbitmq/docker-compose-cluster.yml 启动三节点集群。

故障注入：
  docker stop lihong-rabbitmq-2
  -> 其余节点继续提供服务（Quorum Queue 仍可写入，只要 majority 节点存活）
  -> Management API: curl http://localhost:15672/api/nodes
"""
import time
import json
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)


class RabbitMQHADemo:
    def __init__(self):
        from ..client import get_rabbitmq_connection
        self.mgr = get_rabbitmq_connection()

    def cluster_info(self) -> Dict:
        """通过 Management HTTP API 获取集群信息"""
        try:
            import urllib.request
            import base64
            c = self.mgr.config
            url = f"{self.mgr.management_url()}/api/overview"
            credentials = base64.b64encode(
                f"{c.get('username','guest')}:{c.get('password','guest')}".encode()
            ).decode()
            req = urllib.request.Request(url, headers={"Authorization": f"Basic {credentials}"})
            with urllib.request.urlopen(req, timeout=5) as resp:
                data = json.loads(resp.read())
            return {
                "rabbitmq_version": data.get("rabbitmq_version"),
                "cluster_name": data.get("cluster_name"),
                "message_stats": data.get("message_stats", {}),
                "queue_totals": data.get("queue_totals", {}),
            }
        except Exception as e:
            return {"error": str(e), "note": "Management API 未启用或节点未启动"}

    def quorum_queue_demo(self) -> Dict:
        """Quorum Queue 演示（高可用队列，Raft 一致性）"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()
        q = "lihong.quorum-demo"
        # x-queue-type=quorum 创建 Quorum Queue
        ch.queue_declare(queue=q, durable=True, arguments={"x-queue-type": "quorum"})

        import pika
        messages = [{"id": i, "content": f"Quorum消息{i}"} for i in range(5)]
        ts = time.perf_counter()
        for msg in messages:
            ch.basic_publish(
                exchange="", routing_key=q,
                body=json.dumps(msg).encode(),
                properties=pika.BasicProperties(delivery_mode=2),
            )
        write_ms = round((time.perf_counter() - ts) * 1000, 2)

        received = []
        ts = time.perf_counter()
        while True:
            method, _, body = ch.basic_get(queue=q, auto_ack=True)
            if method is None: break
            received.append(json.loads(body))
        read_ms = round((time.perf_counter() - ts) * 1000, 2)

        ch.queue_delete(queue=q)
        conn.close()
        return {"sent": len(messages), "received": len(received),
                "write_ms": write_ms, "read_ms": read_ms}

    def write_read_probe(self) -> Dict:
        """写读延迟探针"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()
        q = "lihong.ha-probe"
        ch.queue_declare(queue=q, durable=False)

        ts = time.perf_counter()
        ch.basic_publish(exchange="", routing_key=q,
                         body=b"probe",
                         properties=pika.BasicProperties(delivery_mode=1))
        write_ms = round((time.perf_counter() - ts) * 1000, 2)

        ts = time.perf_counter()
        ch.basic_get(queue=q, auto_ack=True)
        read_ms = round((time.perf_counter() - ts) * 1000, 2)

        ch.queue_delete(queue=q)
        conn.close()
        return {"write_ms": write_ms, "read_ms": read_ms}


def run_ha_demo() -> Dict:
    """RabbitMQ 高可用演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        ha = RabbitMQHADemo()

        info = ha.cluster_info()
        if "error" not in info:
            result["steps"].append(f"✓ 集群信息: version={info.get('rabbitmq_version')}, cluster={info.get('cluster_name')}")
        else:
            result["steps"].append(f"⚠ Management API: {info.get('note','unavailable')}")

        quorum = ha.quorum_queue_demo()
        result["steps"].append(f"✓ Quorum Queue: 发送={quorum['sent']}, 接收={quorum['received']}, write={quorum['write_ms']}ms")

        probe = ha.write_read_probe()
        result["steps"].append(f"✓ 写读探针: write={probe['write_ms']}ms, read={probe['read_ms']}ms")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ RabbitMQ 未启动，请参考 docker/rabbitmq/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_ha_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
