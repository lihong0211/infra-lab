# src/rabbitmq/advanced_usage.py
"""
RabbitMQ 特色用法
- 死信队列（Dead Letter Exchange / DLQ）
- 消息 TTL 与队列 TTL
- 优先级队列
- 延迟队列（rabbitmq-delayed-message-exchange 插件）
- RPC 模式（request/reply）
- 消费者限流（basic_qos）
"""
import time
import uuid
import json
import logging
from typing import Dict, Any

from .client import get_rabbitmq_connection, RabbitMQClientManager

logger = logging.getLogger(__name__)


class RabbitMQAdvancedUsage:
    def __init__(self, mgr: RabbitMQClientManager = None):
        self.mgr = mgr or get_rabbitmq_connection()

    # -------- 1. 死信队列 --------
    def dead_letter_queue_demo(self) -> Dict:
        """DLQ：消息 nack / TTL 到期 / 队列满 -> 转移到死信队列"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()

        # 死信交换机和队列
        dlx = "lihong.dlx"
        dlq = "lihong.dead-letter"
        ch.exchange_declare(exchange=dlx, exchange_type="direct", durable=False)
        ch.queue_declare(queue=dlq, durable=False)
        ch.queue_bind(queue=dlq, exchange=dlx, routing_key="dead")

        # 工作队列（绑定死信交换机，消息 TTL=500ms）
        work_q = "lihong.work-with-dlx"
        ch.queue_declare(queue=work_q, durable=False, arguments={
            "x-dead-letter-exchange": dlx,
            "x-dead-letter-routing-key": "dead",
            "x-message-ttl": 500,  # 500ms 后过期
        })

        # 发布消息，不消费 -> 等待过期 -> 进入 DLQ
        for i in range(3):
            ch.basic_publish(exchange="", routing_key=work_q,
                             body=json.dumps({"id": i, "msg": f"待超时消息{i}"}).encode(),
                             properties=pika.BasicProperties(delivery_mode=1))

        time.sleep(0.8)  # 等待 TTL 超时

        # 从 DLQ 消费
        dlq_msgs = []
        while True:
            method, _, body = ch.basic_get(queue=dlq, auto_ack=True)
            if method is None: break
            dlq_msgs.append(json.loads(body))

        ch.queue_delete(queue=work_q)
        ch.queue_delete(queue=dlq)
        ch.exchange_delete(exchange=dlx)
        conn.close()
        return {"published": 3, "dlq_received": len(dlq_msgs), "sample": dlq_msgs[:1]}

    # -------- 2. 优先级队列 --------
    def priority_queue_demo(self) -> Dict:
        """优先级队列：高优先级消息优先被消费"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()
        q = "lihong.priority-queue"
        ch.queue_declare(queue=q, durable=False, arguments={"x-max-priority": 10})

        # 发布不同优先级消息（倒序发布，测试是否按优先级消费）
        messages = [
            (1, "低优先级任务"),
            (5, "中等优先级任务"),
            (10, "紧急任务"),
            (3, "普通任务"),
        ]
        for priority, content in messages:
            ch.basic_publish(
                exchange="", routing_key=q,
                body=content.encode(),
                properties=pika.BasicProperties(priority=priority),
            )

        time.sleep(0.1)
        received_order = []
        while True:
            method, props, body = ch.basic_get(queue=q, auto_ack=True)
            if method is None: break
            received_order.append({"priority": props.priority, "content": body.decode()})

        ch.queue_delete(queue=q)
        conn.close()
        return {
            "sent_order": [p for p, _ in messages],
            "received_order": [m["priority"] for m in received_order],
            "note": "高优先级消息应先被消费",
        }

    # -------- 3. RPC 模式 --------
    def rpc_call(self, request: Dict, timeout_s: float = 3.0) -> Dict:
        """RPC 请求/应答模式（Correlation ID + Reply Queue）"""
        import pika
        conn = self.mgr.new_connection()
        ch = conn.channel()

        # 创建临时回调队列
        result_queue = ch.queue_declare(queue="", exclusive=True).method.queue
        corr_id = str(uuid.uuid4())
        response = [None]

        def on_response(ch, method, props, body):
            if props.correlation_id == corr_id:
                response[0] = json.loads(body)
                ch.basic_ack(delivery_tag=method.delivery_tag)

        ch.basic_consume(queue=result_queue, on_message_callback=on_response)

        # 模拟 RPC Server（同连接简化演示）
        rpc_q = "lihong.rpc-server"
        ch.queue_declare(queue=rpc_q, durable=False)
        ch.basic_publish(
            exchange="", routing_key=rpc_q,
            properties=pika.BasicProperties(
                reply_to=result_queue,
                correlation_id=corr_id,
            ),
            body=json.dumps(request).encode(),
        )

        # 模拟服务端处理并回复
        _, _, req_body = ch.basic_get(queue=rpc_q, auto_ack=True)
        if req_body:
            req_data = json.loads(req_body)
            reply = {"result": req_data.get("n", 0) ** 2, "status": "ok"}
            ch.basic_publish(
                exchange="", routing_key=result_queue,
                properties=pika.BasicProperties(correlation_id=corr_id),
                body=json.dumps(reply).encode(),
            )

        deadline = time.time() + timeout_s
        while response[0] is None and time.time() < deadline:
            conn.process_data_events(time_limit=0.2)

        ch.queue_delete(queue=rpc_q)
        conn.close()
        return response[0] or {"error": "timeout"}


def run_advanced_demo() -> Dict:
    """RabbitMQ 特色用法演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        rmq = RabbitMQAdvancedUsage()

        dlq_r = rmq.dead_letter_queue_demo()
        result["steps"].append(f"✓ 死信队列: 发布={dlq_r['published']}, DLQ收到={dlq_r['dlq_received']}")

        prio_r = rmq.priority_queue_demo()
        result["steps"].append(f"✓ 优先级队列: 发送顺序={prio_r['sent_order']}, 接收顺序={prio_r['received_order']}")

        rpc_r = rmq.rpc_call({"n": 7})
        result["steps"].append(f"✓ RPC 模式: 7² = {rpc_r.get('result')}")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ RabbitMQ 未启动，请参考 docker/rabbitmq/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_advanced_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
