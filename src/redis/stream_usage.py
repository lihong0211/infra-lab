# src/redis/stream_usage.py
"""
Redis Stream 生产环境经典实用场景示例
"""
import time
import json
from typing import Dict

from .client import get_redis
from .data_structures import RedisDataStructures


class StreamUsage:
    """Redis Stream 生产环境场景示例"""

    def __init__(self, redis_client=None):
        self.redis = redis_client or get_redis()
        self.ds = RedisDataStructures(self.redis)

    def scenario1_order_processing(self):
        """
        场景1: 电商订单处理系统
        """
        print("=" * 80)
        print("场景1: 电商订单处理系统")
        print("=" * 80)

        def create_order(order_id: str, user_id: str, items: list, total_amount: float):
            order_data = {
                "order_id": order_id,
                "user_id": user_id,
                "items": json.dumps(items),
                "total_amount": str(total_amount),
                "status": "pending",
                "created_at": str(time.time()),
            }
            message_id = self.ds.stream_produce(
                "order:stream", order_data, max_len=100000
            )
            print(f"  ✓ 订单 {order_id} 已创建，消息ID: {message_id}")
            return message_id

        print("\n1. 创建订单:")
        create_order(
            "ORD001", "user_123", [{"product_id": "P001", "quantity": 2}], 199.00
        )
        create_order(
            "ORD002", "user_456", [{"product_id": "P002", "quantity": 1}], 299.00
        )

        print("\n2. 消费者服务（实际应作为独立服务运行）:")
        print("   - 库存服务：从 Stream 消费订单，扣减库存")
        print("   - 支付服务：从 Stream 消费订单，处理支付")
        print("   - 多个服务可以并行处理，互不干扰")

    def log_collection(self):
        """场景2: 日志收集与分析系统"""
        print("\n" + "=" * 80)
        print("场景2: 日志收集与分析系统")
        print("=" * 80)

        def produce_log(
            service_name: str, level: str, message: str, metadata: Dict = None
        ):
            log_data = {
                "service": service_name,
                "level": level,
                "message": message,
                "timestamp": str(time.time()),
                "metadata": json.dumps(metadata or {}),
            }
            self.ds.stream_produce("logs:stream", log_data, max_len=1000000)

        print("\n1. 应用服务产生日志:")
        produce_log("user_service", "INFO", "User login successful", {"user_id": "123"})
        produce_log("order_service", "INFO", "Order created", {"order_id": "ORD001"})
        produce_log(
            "payment_service",
            "ERROR",
            "Payment failed",
            {"order_id": "ORD001", "error": "Insufficient balance"},
        )
        produce_log("user_service", "WARN", "High memory usage", {"memory": "85%"})
        print("  ✓ 已产生 4 条日志消息")

        print("\n2. 日志处理服务（实际应作为独立服务运行）:")
        print("   - 日志存储服务：消费日志，存储到 Elasticsearch/数据库")
        print("   - 日志分析服务：消费日志，实时统计错误率、响应时间等")
        print("   - 告警服务：消费日志，检测 ERROR 级别日志并发送告警")

    def data_sync(self):
        """场景3: 实时数据同步"""
        print("\n" + "=" * 80)
        print("场景3: 实时数据同步")
        print("=" * 80)

        def capture_data_change(table: str, operation: str, record_id: str, data: Dict):
            change_data = {
                "table": table,
                "operation": operation,
                "record_id": record_id,
                "data": json.dumps(data),
                "timestamp": str(time.time()),
            }
            self.ds.stream_produce(
                "data_sync:stream", change_data, max_len=500000
            )

        print("\n1. 捕获数据变更:")
        capture_data_change(
            "users",
            "INSERT",
            "user_123",
            {"name": "张三", "email": "zhang@example.com"},
        )
        capture_data_change(
            "orders", "UPDATE", "order_456", {"status": "paid", "amount": 199.00}
        )
        capture_data_change("products", "DELETE", "product_789", {})
        print("  ✓ 已捕获 3 条数据变更")

        print("\n2. 数据同步服务（实际应作为独立服务运行）:")
        print("   - 同步服务A：消费变更，同步到 MySQL 从库")
        print("   - 同步服务B：消费变更，同步到 PostgreSQL")
        print("   - 同步服务C：消费变更，更新 Redis 缓存")

    def notification_system(self):
        """场景4: 消息通知系统"""
        print("\n" + "=" * 80)
        print("场景4: 消息通知系统")
        print("=" * 80)

        def send_notification(
            notification_type: str,
            user_id: str,
            title: str,
            content: str,
            channels: list,
        ):
            notification_data = {
                "type": notification_type,
                "user_id": user_id,
                "title": title,
                "content": content,
                "channels": json.dumps(channels),
                "timestamp": str(time.time()),
            }
            self.ds.stream_produce(
                "notification:stream", notification_data, max_len=200000
            )

        print("\n1. 发送通知:")
        send_notification(
            "order",
            "user_123",
            "订单支付成功",
            "您的订单 ORD001 已支付成功",
            ["sms", "email", "push"],
        )
        send_notification(
            "system",
            "user_456",
            "系统维护通知",
            "系统将于今晚 22:00 进行维护",
            ["email", "push"],
        )
        print("  ✓ 已发送 2 条通知")

        print("\n2. 通知渠道服务（实际应作为独立服务运行）:")
        print("   - 短信服务：消费通知，调用短信API发送")
        print("   - 邮件服务：消费通知，发送邮件")
        print("   - 推送服务：消费通知，发送APP推送")
        print("   - 站内信服务：消费通知，保存到数据库")

    def event_sourcing(self):
        """场景5: 事件溯源（Event Sourcing）"""
        print("\n" + "=" * 80)
        print("场景5: 事件溯源（Event Sourcing）")
        print("=" * 80)

        def publish_event(event_type: str, aggregate_id: str, event_data: Dict):
            event = {
                "event_type": event_type,
                "aggregate_id": aggregate_id,
                "event_data": json.dumps(event_data),
                "timestamp": str(time.time()),
                "version": "1.0",
            }
            self.ds.stream_produce("events:stream", event, max_len=10000000)

        print("\n1. 发布领域事件:")
        publish_event(
            "UserCreated", "user_123", {"name": "张三", "email": "zhang@example.com"}
        )
        publish_event(
            "OrderPlaced", "order_456", {"user_id": "user_123", "amount": 199.00}
        )
        publish_event(
            "PaymentCompleted",
            "payment_789",
            {"order_id": "order_456", "amount": 199.00},
        )
        print("  ✓ 已发布 3 个领域事件")

        print("\n2. 事件处理服务（实际应作为独立服务运行）:")
        print("   - 事件存储服务：消费事件，持久化到事件存储")
        print("   - 读模型更新服务：消费事件，更新查询用的读模型")
        print("   - 事件分析服务：消费事件，进行数据分析和报表生成")


def run_all_scenarios():
    """运行所有 Stream 场景（可压测入口）"""
    usage = StreamUsage()
    usage.scenario1_order_processing()
    usage.log_collection()
    usage.data_sync()
    usage.notification_system()
    usage.event_sourcing()
    print("\n" + "=" * 80)
    print("所有场景演示完成！")
    print("=" * 80)


if __name__ == "__main__":
    run_all_scenarios()
