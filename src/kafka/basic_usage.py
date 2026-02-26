# src/kafka/basic_usage.py
"""
Kafka 基础用法
- Topic 管理
- Producer 发送消息
- Consumer 消费消息（含同步/异步）
- 消费组与分区分配
"""
import time
import json
import logging
from typing import Dict, List, Any, Optional

from .client import KafkaClientManager, _get_manager

logger = logging.getLogger(__name__)

TOPIC_BASIC = "lihong.basic.demo"
TOPIC_ORDERS = "lihong.orders"


class KafkaBasicUsage:
    """Kafka 基础操作演示"""

    def __init__(self, manager: KafkaClientManager = None):
        self.mgr = manager or _get_manager()

    # ==================== 1. Topic 管理 ====================

    def setup_topics(self):
        """确保演示 Topic 存在"""
        for topic in [TOPIC_BASIC, TOPIC_ORDERS]:
            self.mgr.ensure_topic(topic, num_partitions=3, replication_factor=1)

    # ==================== 2. 生产者 ====================

    def produce_messages(self, topic: str, messages: List[Dict], key_field: str = None) -> List[Dict]:
        """批量发送消息，返回发送结果"""
        producer = self.mgr.create_producer()
        results = []
        try:
            for msg in messages:
                key = str(msg.get(key_field)) if key_field and key_field in msg else None
                future = producer.send(topic, value=msg, key=key)
                record_metadata = future.get(timeout=10)
                results.append({
                    "topic": record_metadata.topic,
                    "partition": record_metadata.partition,
                    "offset": record_metadata.offset,
                    "key": key,
                })
            producer.flush()
        finally:
            producer.close()
        return results

    def produce_with_callback(self, topic: str, messages: List[Dict]) -> int:
        """异步发送（带回调），返回成功数"""
        success_count = [0]
        error_count = [0]

        def on_send_success(metadata):
            success_count[0] += 1

        def on_send_error(exc):
            error_count[0] += 1
            logger.error(f"消息发送失败: {exc}")

        producer = self.mgr.create_producer()
        try:
            for msg in messages:
                producer.send(topic, value=msg).add_callback(on_send_success).add_errback(on_send_error)
            producer.flush()
        finally:
            producer.close()
        return success_count[0]

    # ==================== 3. 消费者 ====================

    def consume_messages(self, topic: str, group_id: str = None, max_messages: int = 10, timeout_ms: int = 3000) -> List[Dict]:
        """消费消息，最多消费 max_messages 条"""
        consumer = self.mgr.create_consumer(
            topic,
            group_id=group_id or f"lihong-basic-{int(time.time())}",
            consumer_timeout_ms=timeout_ms,
        )
        messages = []
        try:
            for msg in consumer:
                messages.append({
                    "partition": msg.partition,
                    "offset": msg.offset,
                    "key": msg.key.decode() if msg.key else None,
                    "value": msg.value,
                    "timestamp": msg.timestamp,
                })
                if len(messages) >= max_messages:
                    break
        except StopIteration:
            pass
        finally:
            consumer.close()
        return messages

    def consume_with_manual_commit(self, topic: str, group_id: str, max_messages: int = 5) -> List[Dict]:
        """手动提交偏移量（提高消费可靠性）"""
        consumer = self.mgr.create_consumer(
            topic,
            group_id=group_id,
            enable_auto_commit=False,
            consumer_timeout_ms=3000,
        )
        messages = []
        try:
            for msg in consumer:
                messages.append({"partition": msg.partition, "offset": msg.offset, "value": msg.value})
                consumer.commit()  # 处理完再提交
                if len(messages) >= max_messages:
                    break
        except StopIteration:
            pass
        finally:
            consumer.close()
        return messages

    # ==================== 4. 分区信息 ====================

    def get_partition_info(self, topic: str) -> Dict:
        """获取 Topic 分区信息"""
        consumer = self.mgr.create_consumer(topic, consumer_timeout_ms=1000)
        try:
            partitions = consumer.partitions_for_topic(topic)
            return {
                "topic": topic,
                "partition_count": len(partitions) if partitions else 0,
                "partitions": list(partitions) if partitions else [],
            }
        finally:
            consumer.close()


def run_basic_demo() -> Dict:
    """
    Kafka 基础用法演示（可压测入口）
    无交互、单次执行，返回耗时与结果摘要。
    """
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        kb = KafkaBasicUsage()

        # 1. 确保 Topic 存在
        kb.setup_topics()
        result["steps"].append(f"✓ Topic 初始化: {TOPIC_BASIC}, {TOPIC_ORDERS}")

        # 2. 生产者同步发送
        orders = [
            {"order_id": f"ORD{i:04d}", "user_id": f"user_{i % 10}", "amount": float(i * 29.9 + 9.9), "ts": int(time.time() * 1000)}
            for i in range(1, 6)
        ]
        send_results = kb.produce_messages(TOPIC_ORDERS, orders, key_field="order_id")
        result["steps"].append(f"✓ 同步发送 {len(send_results)} 条订单消息")

        # 3. 分区信息
        pinfo = kb.get_partition_info(TOPIC_ORDERS)
        result["steps"].append(f"✓ 分区信息: {pinfo['partition_count']} 个分区")

        # 4. 消费验证
        msgs = kb.consume_messages(TOPIC_ORDERS, max_messages=5, timeout_ms=4000)
        result["steps"].append(f"✓ 消费到 {len(msgs)} 条消息")
        if msgs:
            result["sample_message"] = msgs[0]

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ Kafka 未启动，请参考 docker/kafka/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_basic_demo()
    for step in r.get("steps", []):
        print(step)
    if r.get("error"):
        print(f"✗ 错误: {r['error']}")
    print(f"总耗时: {r['latency_ms']} ms")
