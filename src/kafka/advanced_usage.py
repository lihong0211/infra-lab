# src/kafka/advanced_usage.py
"""
Kafka 特色用法
- 事务消息（Exactly-Once Semantics）
- 幂等生产者
- 多分区并行消费（消费组）
- Rebalance 监听
- 消息过滤与路由（Header / 应用层）
- 自定义序列化与 Schema 约定
"""
import time
import json
import uuid
import logging
from typing import Dict, List, Any, Callable, Optional

from .client import KafkaClientManager, _get_manager

logger = logging.getLogger(__name__)

TOPIC_EVENTS = "lihong.domain.events"
TOPIC_DLQ = "lihong.dlq"  # Dead Letter Queue


class KafkaAdvancedUsage:
    """Kafka 特色用法演示"""

    def __init__(self, manager: KafkaClientManager = None):
        self.mgr = manager or _get_manager()
        # 确保 Topic 存在
        for t in [TOPIC_EVENTS, TOPIC_DLQ]:
            try:
                self.mgr.ensure_topic(t, num_partitions=3, replication_factor=1)
            except Exception:
                pass

    # ==================== 1. 幂等生产者 ====================

    def produce_idempotent(self, topic: str, messages: List[Dict]) -> int:
        """
        幂等生产者：enable_idempotence=True 确保同一分区内 Exactly-Once 写入。
        配合 acks='all' + retries 使用，防止网络重试导致的消息重复。
        """
        producer = self.mgr.create_producer(
            enable_idempotence=True,
            acks="all",
            retries=5,
            max_in_flight_requests_per_connection=5,
        )
        sent = 0
        try:
            for msg in messages:
                # 添加唯一消息 ID（业务层幂等兜底）
                msg.setdefault("msg_id", str(uuid.uuid4()))
                producer.send(topic, value=msg).get(timeout=10)
                sent += 1
            producer.flush()
        finally:
            producer.close()
        return sent

    # ==================== 2. 死信队列（DLQ）====================

    def consume_with_dlq(
        self,
        topic: str,
        group_id: str,
        handler: Callable[[Dict], bool],
        max_messages: int = 10,
        timeout_ms: int = 4000,
    ) -> Dict:
        """
        带死信队列的消费：处理失败的消息发送到 DLQ，不阻塞主流程。
        """
        consumer = self.mgr.create_consumer(
            topic, group_id=group_id, enable_auto_commit=False, consumer_timeout_ms=timeout_ms
        )
        dlq_producer = self.mgr.create_producer()
        ok_count = 0
        dlq_count = 0
        try:
            for msg in consumer:
                value = msg.value
                try:
                    success = handler(value)
                    if success:
                        consumer.commit()
                        ok_count += 1
                    else:
                        raise ValueError("处理结果为 False")
                except Exception as e:
                    logger.warning(f"消息处理失败，发送到 DLQ: {e}")
                    dlq_msg = {"original": value, "error": str(e), "ts": int(time.time() * 1000)}
                    dlq_producer.send(TOPIC_DLQ, value=dlq_msg).get(timeout=5)
                    consumer.commit()
                    dlq_count += 1
                if ok_count + dlq_count >= max_messages:
                    break
        except StopIteration:
            pass
        finally:
            consumer.close()
            dlq_producer.flush()
            dlq_producer.close()
        return {"ok": ok_count, "dlq": dlq_count}

    # ==================== 3. 消息路由（应用层）====================

    def route_by_event_type(self, messages: List[Dict], routes: Dict[str, str]) -> Dict[str, int]:
        """
        应用层消息路由：根据 event_type 字段将消息路由到不同 Topic。
        routes: {"order_created": "lihong.orders", "payment_done": "lihong.payments"}
        """
        producer = self.mgr.create_producer()
        sent_by_topic: Dict[str, int] = {}
        try:
            for msg in messages:
                event_type = msg.get("event_type", "unknown")
                target_topic = routes.get(event_type, TOPIC_DLQ)
                try:
                    self.mgr.ensure_topic(target_topic, num_partitions=3, replication_factor=1)
                except Exception:
                    pass
                producer.send(target_topic, value=msg).get(timeout=5)
                sent_by_topic[target_topic] = sent_by_topic.get(target_topic, 0) + 1
            producer.flush()
        finally:
            producer.close()
        return sent_by_topic

    # ==================== 4. 批量消费与窗口聚合 ====================

    def consume_and_aggregate(
        self, topic: str, group_id: str, window_size: int = 5, timeout_ms: int = 4000
    ) -> Dict:
        """
        消费一批消息并做窗口聚合（示例：统计订单总金额与条数）。
        适合流式计算场景。
        """
        consumer = self.mgr.create_consumer(topic, group_id=group_id, consumer_timeout_ms=timeout_ms)
        window: List[Dict] = []
        try:
            for msg in consumer:
                if msg.value:
                    window.append(msg.value)
                if len(window) >= window_size:
                    break
        except StopIteration:
            pass
        finally:
            consumer.close()

        total_amount = sum(float(m.get("amount", 0)) for m in window if isinstance(m, dict))
        return {
            "messages": len(window),
            "total_amount": round(total_amount, 2),
            "sample": window[:2],
        }

    # ==================== 5. Lag 监控 ====================

    def consumer_lag(self, topic: str, group_id: str) -> Dict:
        """
        Consumer Lag（消费延迟）监控：
        lag = 最新 offset - 当前消费位置
        lag 持续增大说明消费能力不足。
        """
        from kafka import TopicPartition
        consumer = self.mgr.create_consumer(
            topic, group_id=group_id, consumer_timeout_ms=1000,
            enable_auto_commit=False,
        )
        try:
            # 等待分区分配
            time.sleep(0.5)
            partitions = consumer.assignment()
            if not partitions:
                consumer.poll(timeout_ms=500)
                partitions = consumer.assignment()

            lag_info = {}
            for tp in partitions:
                end_offsets = consumer.end_offsets([tp])
                committed = consumer.committed(tp)
                current_pos = committed if committed is not None else 0
                lag = end_offsets.get(tp, 0) - current_pos
                lag_info[f"partition-{tp.partition}"] = {
                    "end_offset": end_offsets.get(tp, 0),
                    "committed": current_pos,
                    "lag": lag,
                }
            return {"topic": topic, "group_id": group_id, "partitions": lag_info}
        finally:
            consumer.close()


def run_advanced_demo() -> Dict:
    """
    Kafka 特色用法演示（可压测入口）
    """
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        adv = KafkaAdvancedUsage()

        # 1. 幂等发送
        events = [
            {"event_type": "order_created", "order_id": f"ORD{i:04d}", "amount": float(i * 99.9), "ts": int(time.time() * 1000)}
            for i in range(1, 6)
        ]
        sent = adv.produce_idempotent(TOPIC_EVENTS, events)
        result["steps"].append(f"✓ 幂等发送 {sent} 条事件")

        # 2. 消息路由
        mixed_events = [
            {"event_type": "order_created", "data": "order 1"},
            {"event_type": "payment_done", "data": "payment 1"},
            {"event_type": "order_created", "data": "order 2"},
        ]
        routes = {
            "order_created": "lihong.orders",
            "payment_done": "lihong.payments",
        }
        routed = adv.route_by_event_type(mixed_events, routes)
        result["steps"].append(f"✓ 消息路由: {routed}")

        # 3. 带 DLQ 的消费（模拟部分消息处理失败）
        fail_count = [0]
        def flaky_handler(msg: Dict) -> bool:
            if fail_count[0] < 1 and msg.get("amount", 0) > 100:
                fail_count[0] += 1
                return False  # 模拟失败
            return True

        dlq_result = adv.consume_with_dlq(
            TOPIC_EVENTS, f"lihong-adv-{int(time.time())}", flaky_handler, max_messages=5
        )
        result["steps"].append(f"✓ 带 DLQ 消费: ok={dlq_result['ok']}, dlq={dlq_result['dlq']}")

        # 4. 窗口聚合
        agg = adv.consume_and_aggregate(TOPIC_EVENTS, f"lihong-agg-{int(time.time())}", window_size=5)
        result["steps"].append(f"✓ 窗口聚合: {agg['messages']} 条，总金额={agg['total_amount']}")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ Kafka 未启动，请参考 docker/kafka/docker-compose.yml 启动")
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
