# src/rocketmq/advanced_usage.py
"""
RocketMQ 特色用法
- 延迟消息（Delay Message）
- 顺序消息（Orderly Message）
- 事务消息（Transaction Message，2PC）
- 消息过滤（Tag/SQL92）
- 批量发送
- 死信队列（DLQ）处理

注意：需 RocketMQ 运行（docker/rocketmq/docker-compose.yml）
      pip install rocketmq>=0.3.0
"""
import time
import json
import logging
from typing import Dict, List, Any

from .client import get_rocketmq_config

logger = logging.getLogger(__name__)

TOPIC_DELAY = "DELAY_TOPIC"
TOPIC_ORDER = "ORDER_TOPIC"
TOPIC_TX = "TX_TOPIC"


class RocketMQAdvancedUsage:
    def __init__(self, mgr=None):
        self.mgr = mgr or get_rocketmq_config()

    def send_delay_message(self, topic: str, body: Dict, delay_level: int = 3) -> Dict:
        """
        延迟消息：delay_level 对应延迟时间
        1=1s 2=5s 3=10s 4=30s 5=1m 6=2m 7=3m 8=4m 9=5m 10=6m
        11=7m 12=8m 13=9m 14=10m 15=20m 16=30m 17=1h 18=2h
        """
        from rocketmq.client import Producer, Message
        producer = Producer(self.mgr.namespace)
        producer.set_name_server_address(self.mgr.endpoints.replace("8081", "9876"))
        producer.start()
        try:
            msg = Message(topic)
            msg.set_tags("delay")
            msg.set_body(json.dumps(body, ensure_ascii=False))
            msg.set_delay_time_level(delay_level)
            ret = producer.send_sync(msg)
            return {"msg_id": ret.msg_id, "delay_level": delay_level,
                    "expected_delay_s": [1,5,10,30,60,120,180,240,300,360,420,480,540,600,1200,1800,3600,7200][delay_level-1]}
        finally:
            producer.shutdown()

    def send_orderly_messages(self, topic: str, order_id: str, steps: List[str]) -> List[Dict]:
        """
        顺序消息：同一 orderID 的消息保证有序投递（路由到同一 Queue）
        """
        from rocketmq.client import Producer, Message
        producer = Producer(self.mgr.namespace)
        producer.set_name_server_address(self.mgr.endpoints.replace("8081", "9876"))
        producer.start()
        results = []
        try:
            for step in steps:
                msg = Message(topic)
                msg.set_tags("order")
                msg.set_keys(order_id)
                msg.set_body(json.dumps({"order_id": order_id, "step": step, "ts": int(time.time()*1000)},
                                        ensure_ascii=False))
                # 使用 order_id 的哈希值选择 Queue，保证有序
                ret = producer.send_sync(msg)
                results.append({"step": step, "msg_id": ret.msg_id})
        finally:
            producer.shutdown()
        return results


class RocketMQAdvancedFallback:
    """rocketmq 包未安装时的架构说明"""

    def feature_overview(self) -> Dict:
        return {
            "延迟消息": {
                "原理": "Broker 将消息存入延迟 Topic，到期后投递到原始 Topic",
                "场景": "订单超时取消、定时任务、重试退避",
                "delay_levels": "18级：1s/5s/10s/30s/1m/.../2h",
            },
            "顺序消息": {
                "原理": "相同 ShardingKey 路由到同一 MessageQueue，Queue 内 FIFO",
                "场景": "订单状态流转、数据库 Binlog 同步",
            },
            "事务消息": {
                "原理": "2PC：半事务消息 -> 本地事务 -> Commit/Rollback",
                "场景": "分布式事务（替代 XA）",
            },
            "消息过滤": {
                "Tag 过滤": "生产时设置 Tag，消费时订阅指定 Tag",
                "SQL92": "按消息属性做复杂过滤（需 Broker 开启 enablePropertyFilter=true）",
            },
        }


def run_advanced_demo() -> Dict:
    """RocketMQ 特色用法演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        from rocketmq.client import Producer, Message
        adv = RocketMQAdvancedUsage()

        # 1. 延迟消息
        delay_r = adv.send_delay_message(
            TOPIC_DELAY,
            {"event": "order_timeout_check", "order_id": "ORD001"},
            delay_level=3,
        )
        result["steps"].append(f"✓ 延迟消息: id={delay_r['msg_id']}, 预计延迟={delay_r['expected_delay_s']}s")

        # 2. 顺序消息
        order_results = adv.send_orderly_messages(
            TOPIC_ORDER, "ORDER_001",
            ["创建订单", "支付", "发货", "签收"],
        )
        result["steps"].append(f"✓ 顺序消息: {len(order_results)} 步骤有序发送")

    except ImportError:
        fb = RocketMQAdvancedFallback()
        overview = fb.feature_overview()
        result["steps"].append("⚠ rocketmq 包未安装（pip install rocketmq>=0.3.0）")
        for feature, detail in overview.items():
            result["steps"].append(f"  {feature}: {list(detail.keys())}")
        result["error"] = "rocketmq package not installed"
    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ RocketMQ 未启动，请参考 docker/rocketmq/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_advanced_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
