# src/rocketmq/basic_usage.py
"""
RocketMQ 基础用法
- Producer 发送普通消息（同步/异步/单向）
- Consumer 消费消息（Push 模式）
- Topic 与 Tag 过滤
- 消息属性

注意：需要 RocketMQ Broker + NameServer 运行。
      本地开发使用 docker/rocketmq/docker-compose.yml 启动。
      Python 客户端：pip install rocketmq>=0.3.0
"""
import time
import json
import logging
from typing import Dict, List, Any

from .client import get_rocketmq_config, RocketMQClientManager

logger = logging.getLogger(__name__)

TOPIC_BASIC = "BASIC_DEMO"
TOPIC_ORDERS = "ORDER_TOPIC"


class RocketMQBasicUsage:
    def __init__(self, mgr: RocketMQClientManager = None):
        self.mgr = mgr or get_rocketmq_config()

    def _check_available(self):
        try:
            from rocketmq.client import Producer
            return True
        except ImportError:
            return False

    def send_sync(self, topic: str, messages: List[Dict], tag: str = "*") -> List[Dict]:
        """同步发送（等待 Broker 确认后返回）"""
        from rocketmq.client import Producer, Message
        producer = Producer(self.mgr.namespace)
        producer.set_name_server_address(self.mgr.endpoints.replace("8081", "9876"))
        producer.start()
        results = []
        try:
            for msg_data in messages:
                msg = Message(topic)
                msg.set_tags(tag)
                msg.set_body(json.dumps(msg_data, ensure_ascii=False))
                msg.set_property("source", "lihong-demo")
                ret = producer.send_sync(msg)
                results.append({
                    "status": str(ret.status),
                    "msg_id": ret.msg_id,
                    "offset": ret.offset,
                })
        finally:
            producer.shutdown()
        return results

    def consume_messages(self, topic: str, tag: str = "*",
                         group: str = "lihong-demo-group", max_messages: int = 5,
                         timeout_s: int = 5) -> List[Dict]:
        """Push 消费者（阻塞等待指定数量或超时）"""
        from rocketmq.client import PushConsumer, ConsumeStatus
        received = []
        done = [False]

        def callback(msg):
            received.append({
                "topic": msg.topic,
                "tags": msg.tags,
                "body": msg.body.decode() if isinstance(msg.body, bytes) else msg.body,
                "id": msg.id,
            })
            if len(received) >= max_messages:
                done[0] = True
            return ConsumeStatus.CONSUME_SUCCESS

        consumer = PushConsumer(group)
        consumer.set_name_server_address(self.mgr.endpoints.replace("8081", "9876"))
        consumer.subscribe(topic, callback, tag)
        consumer.start()
        deadline = time.time() + timeout_s
        while not done[0] and time.time() < deadline:
            time.sleep(0.2)
        consumer.shutdown()
        return received


class RocketMQBasicUsageFallback:
    """当 rocketmq 包未安装时的降级实现（演示架构概念）"""
    def __init__(self, mgr=None):
        self.mgr = mgr or get_rocketmq_config()

    def demo_architecture(self) -> Dict:
        return {
            "components": {
                "NameServer": "服务发现与路由，无状态，可集群部署",
                "Broker": "消息存储与转发，主从架构，持久化到 CommitLog",
                "Producer": "消息生产者，支持同步/异步/单向发送",
                "Consumer": "消费者，支持 Push/Pull 模式，消费组负载均衡",
            },
            "features": [
                "顺序消息（Global/Partial Order）",
                "延迟消息（18 个延迟级别）",
                "事务消息（2PC 分布式事务）",
                "消息过滤（Tag/SQL92）",
                "死信队列（DLQ）",
            ],
            "docker_start": "docker compose -f docker/rocketmq/docker-compose.yml up -d",
        }


def run_basic_demo() -> Dict:
    """RocketMQ 基础用法演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        from rocketmq.client import Producer, Message, PushConsumer, ConsumeStatus

        mgr = get_rocketmq_config()
        ns_addr = mgr.endpoints.replace("8081", "9876")

        # 1. 同步发送
        producer = Producer(mgr.namespace)
        producer.set_name_server_address(ns_addr)
        producer.start()
        sent = []
        try:
            for i in range(3):
                msg = Message(TOPIC_BASIC)
                msg.set_tags("demo")
                msg.set_body(json.dumps({"seq": i, "content": f"测试消息{i}", "ts": int(time.time()*1000)},
                                        ensure_ascii=False))
                ret = producer.send_sync(msg)
                sent.append({"id": ret.msg_id, "status": str(ret.status)})
        finally:
            producer.shutdown()
        result["steps"].append(f"✓ 同步发送 {len(sent)} 条消息")

        # 2. 消费（短暂监听）
        received = []
        def callback(msg):
            received.append(msg.id)
            return ConsumeStatus.CONSUME_SUCCESS

        consumer = PushConsumer(f"{mgr.namespace}-basic-consumer")
        consumer.set_name_server_address(ns_addr)
        consumer.subscribe(TOPIC_BASIC, callback, "demo")
        consumer.start()
        time.sleep(3)
        consumer.shutdown()
        result["steps"].append(f"✓ 消费到 {len(received)} 条消息")

    except ImportError:
        fb = RocketMQBasicUsageFallback()
        arch = fb.demo_architecture()
        result["steps"].append(f"⚠ rocketmq 包未安装（pip install rocketmq>=0.3.0）")
        result["steps"].append(f"  架构说明: {list(arch['components'].keys())}")
        result["steps"].append(f"  启动命令: {arch['docker_start']}")
        result["error"] = "rocketmq package not installed"
    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ RocketMQ 未启动，请参考 docker/rocketmq/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_basic_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
