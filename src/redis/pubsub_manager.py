# src/redis/pubsub_manager.py
"""
发布订阅模式
"""
import json
import threading
import logging
from typing import Callable, Any

logger = logging.getLogger(__name__)


class PubSubManager:
    """Redis 发布订阅管理器"""

    def __init__(self, redis_client):
        self.redis = redis_client
        self.pubsub = self.redis.pubsub()
        self.handlers = {}
        self.running = False
        self.thread = None

    def subscribe(self, channel: str, handler: Callable):
        """订阅频道"""
        if channel not in self.handlers:
            self.handlers[channel] = []
            self.pubsub.subscribe(channel)
            logger.info(f"订阅频道: {channel}")
        self.handlers[channel].append(handler)

    def unsubscribe(self, channel: str, handler: Callable = None):
        """取消订阅"""
        if channel in self.handlers:
            if handler:
                if handler in self.handlers[channel]:
                    self.handlers[channel].remove(handler)
            else:
                self.handlers[channel].clear()
            if not self.handlers[channel]:
                self.pubsub.unsubscribe(channel)
                del self.handlers[channel]
                logger.info(f"取消订阅频道: {channel}")

    def publish(self, channel: str, message: Any):
        """发布消息"""
        if isinstance(message, (dict, list)):
            message = json.dumps(message)
        return self.redis.publish(channel, message)

    def pattern_subscribe(self, pattern: str, handler: Callable):
        """模式订阅"""
        if pattern not in self.handlers:
            self.handlers[pattern] = []
            self.pubsub.psubscribe(pattern)
            logger.info(f"模式订阅: {pattern}")
        self.handlers[pattern].append(handler)

    def _message_handler(self):
        """消息处理循环"""
        for message in self.pubsub.listen():
            if not self.running:
                break
            if message["type"] == "message":
                channel = message["channel"]
                data = message["data"]
                try:
                    data = json.loads(data)
                except Exception:
                    pass
                if channel in self.handlers:
                    for handler in self.handlers[channel]:
                        try:
                            handler(data)
                        except Exception as e:
                            logger.error(f"消息处理错误: {e}")
            elif message["type"] == "pmessage":
                pattern = message["pattern"]
                channel = message["channel"]
                data = message["data"]
                try:
                    data = json.loads(data)
                except Exception:
                    pass
                if pattern in self.handlers:
                    for handler in self.handlers[pattern]:
                        try:
                            handler(channel, data)
                        except Exception as e:
                            logger.error(f"模式消息处理错误: {e}")

    def start(self):
        """启动订阅线程"""
        if not self.running:
            self.running = True
            self.thread = threading.Thread(target=self._message_handler)
            self.thread.daemon = True
            self.thread.start()
            logger.info("发布订阅管理器已启动")

    def stop(self):
        """停止订阅"""
        self.running = False
        if self.thread:
            self.thread.join(timeout=5)
        self.pubsub.close()
        logger.info("发布订阅管理器已停止")
