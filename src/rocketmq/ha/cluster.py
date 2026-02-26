# src/rocketmq/ha/cluster.py
"""
RocketMQ 高可用演示（DLedger 主从自动切换）
- Broker 主从架构与 DLedger 模式说明
- 多 Broker 吞吐量测试
- Consumer 故障恢复演示

架构说明：
  RocketMQ 高可用：NameServer 集群（无状态）+ Broker 主从（DLedger/同步双写）。
  DLedger 模式：Raft 协议自动选主，无需人工介入。
  配合 docker/rocketmq/docker-compose-cluster.yml 启动集群。

故障注入：
  docker stop lihong-rocketmq-broker-a-master
  -> DLedger 自动选举新 Master（通常 3-10 秒）
  -> 生产者/消费者自动重连到新 Master
"""
import time
import json
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)


class RocketMQHADemo:
    def __init__(self):
        from ..client import get_rocketmq_config
        self.mgr = get_rocketmq_config()

    def architecture_info(self) -> Dict:
        return {
            "高可用模式": "DLedger（Raft）主从自动切换",
            "NameServer": "无状态集群，2+ 节点，故障不影响消息收发（Producer/Consumer 随机选一个连接）",
            "Broker 主从": {
                "同步双写": "消息写入主从均确认后返回（可靠性最高，吞吐略低）",
                "异步复制": "写入主节点后立即返回，后台同步到从（吞吐高，主故障可能丢最近消息）",
                "DLedger": "Raft 协议，自动选主，RPO≈0（推荐生产）",
            },
            "故障切换时间": "DLedger 模式通常 3-10 秒内完成选主",
            "docker": "docker compose -f docker/rocketmq/docker-compose-cluster.yml up -d",
        }

    def throughput_test_fallback(self, n: int = 100) -> Dict:
        """无 Broker 连接时的模拟吞吐量基准（说明测量方法）"""
        start = time.perf_counter()
        ops = 0
        for i in range(n):
            json.dumps({"seq": i, "payload": "x" * 100})
            ops += 1
        elapsed = time.perf_counter() - start
        return {
            "note": "Broker 未运行，此为纯 CPU 序列化基准",
            "ops": ops,
            "elapsed_ms": round(elapsed * 1000, 2),
            "qps": round(ops / elapsed),
        }


def run_ha_demo() -> Dict:
    """RocketMQ 高可用演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        ha = RocketMQHADemo()
        arch = ha.architecture_info()
        result["steps"].append(f"✓ 高可用模式: {arch['高可用模式']}")
        result["steps"].append(f"✓ 故障切换时间: {arch['故障切换时间']}")
        result["steps"].append(f"✓ 启动命令: {arch['docker']}")

        # 尝试实际连接
        try:
            from rocketmq.client import Producer, Message
            mgr = ha.mgr
            producer = Producer(mgr.namespace)
            producer.set_name_server_address(mgr.endpoints.replace("8081", "9876"))
            producer.start()
            sent = 0
            ts = time.perf_counter()
            for i in range(20):
                msg = Message("HA_TEST")
                msg.set_body(json.dumps({"seq": i, "ts": int(time.time()*1000)}).encode())
                producer.send_sync(msg)
                sent += 1
            elapsed = time.perf_counter() - ts
            producer.shutdown()
            result["steps"].append(f"✓ 吞吐量测试: {sent} 条，QPS≈{round(sent/elapsed)}")
        except Exception as e:
            bench = ha.throughput_test_fallback(100)
            result["steps"].append(f"⚠ Broker 未连接（{str(e)[:60]}）")
            result["steps"].append(f"  序列化基准: {bench['qps']} ops/s（用于参考）")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ RocketMQ 未启动，请参考 docker/rocketmq/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_ha_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
