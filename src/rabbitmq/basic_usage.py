# src/rabbitmq/basic_usage.py
"""
RabbitMQ 基础用法
- Direct Exchange（点对点路由）
- Fanout Exchange（广播）
- Topic Exchange（通配符路由）
- 消息确认（ack/nack）
- 持久化（durable queue + persistent message）
"""
import time
import json
import logging
from typing import Dict, List, Any

from .client import get_rabbitmq_connection, RabbitMQClientManager

logger = logging.getLogger(__name__)


class RabbitMQBasicUsage:
    def __init__(self, mgr: RabbitMQClientManager = None):
        self.mgr = mgr or get_rabbitmq_connection()

    # -------- 1. Direct Exchange --------
    def direct_send_receive(self, queue: str, messages: List[Dict]) -> Dict:
        """Direct 发送并接收（同连接演示，实际应分离）"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()
        ch.queue_declare(queue=queue, durable=True)

        # 发送
        for msg in messages:
            ch.basic_publish(
                exchange="",
                routing_key=queue,
                body=json.dumps(msg, ensure_ascii=False).encode(),
                properties=pika.BasicProperties(delivery_mode=2),  # 持久化
            )

        # 接收
        received = []
        def callback(ch, method, props, body):
            received.append(json.loads(body))
            ch.basic_ack(delivery_tag=method.delivery_tag)

        ch.basic_qos(prefetch_count=len(messages))
        ch.basic_consume(queue=queue, on_message_callback=callback)
        deadline = time.time() + 3
        while len(received) < len(messages) and time.time() < deadline:
            conn.process_data_events(time_limit=0.5)

        ch.queue_delete(queue=queue)
        conn.close()
        return {"sent": len(messages), "received": len(received)}

    # -------- 2. Fanout Exchange --------
    def fanout_publish(self, exchange: str, messages: List[Dict], num_consumers: int = 2) -> Dict:
        """Fanout 广播：一条消息投递到所有绑定队列"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()
        ch.exchange_declare(exchange=exchange, exchange_type="fanout", durable=True)

        # 创建多个消费队列绑定到 fanout exchange
        queues = [f"fanout_q_{i}" for i in range(num_consumers)]
        for q in queues:
            ch.queue_declare(queue=q, durable=False)
            ch.queue_bind(queue=q, exchange=exchange)

        # 发布
        for msg in messages:
            ch.basic_publish(
                exchange=exchange, routing_key="",
                body=json.dumps(msg, ensure_ascii=False).encode(),
                properties=pika.BasicProperties(delivery_mode=1),
            )

        # 各队列消费计数
        received_per_queue = {}
        for q in queues:
            count = 0
            while True:
                method, _, body = ch.basic_get(queue=q, auto_ack=True)
                if method is None:
                    break
                count += 1
            received_per_queue[q] = count
            ch.queue_delete(queue=q)

        ch.exchange_delete(exchange=exchange)
        conn.close()
        return {"published": len(messages), "queues": received_per_queue}

    # -------- 3. Topic Exchange --------
    def topic_routing(self, exchange: str) -> Dict:
        """Topic Exchange：通配符路由（* 匹配一个词，# 匹配多个词）"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()
        ch.exchange_declare(exchange=exchange, exchange_type="topic", durable=False)

        bindings = {
            "q_all_order": "order.#",
            "q_pay_only": "order.pay.*",
            "q_all_log": "#.log",
        }
        for q, pattern in bindings.items():
            ch.queue_declare(queue=q, durable=False)
            ch.queue_bind(queue=q, exchange=exchange, routing_key=pattern)

        test_messages = [
            ("order.create.web", "创建订单"),
            ("order.pay.alipay", "支付宝支付"),
            ("order.pay.wechat", "微信支付"),
            ("system.error.log", "系统错误日志"),
            ("order.pay.wechat.log", "支付日志"),
        ]
        for routing_key, content in test_messages:
            ch.basic_publish(exchange=exchange, routing_key=routing_key,
                             body=content.encode())

        result = {}
        for q in bindings:
            count = 0
            while True:
                method, _, _ = ch.basic_get(queue=q, auto_ack=True)
                if method is None: break
                count += 1
            result[q] = {"pattern": bindings[q], "received": count}
            ch.queue_delete(queue=q)

        ch.exchange_delete(exchange=exchange)
        conn.close()
        return result


def run_basic_demo() -> Dict:
    """RabbitMQ 基础用法演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        rmq = RabbitMQBasicUsage()

        # 1. Direct
        messages = [{"id": i, "content": f"消息{i}", "ts": int(time.time()*1000)} for i in range(5)]
        direct_r = rmq.direct_send_receive("lihong.direct.demo", messages)
        result["steps"].append(f"✓ Direct Exchange: 发送={direct_r['sent']}, 接收={direct_r['received']}")

        # 2. Fanout
        fanout_r = rmq.fanout_publish("lihong.fanout.demo", messages[:3], num_consumers=2)
        result["steps"].append(f"✓ Fanout Exchange: 发布={fanout_r['published']}, 队列分布={fanout_r['queues']}")

        # 3. Topic
        topic_r = rmq.topic_routing("lihong.topic.demo")
        result["steps"].append(f"✓ Topic Exchange: {topic_r}")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ RabbitMQ 未启动，请参考 docker/rabbitmq/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_basic_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
