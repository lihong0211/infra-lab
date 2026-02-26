# src/elasticsearch/client.py
"""
Elasticsearch 连接与配置
"""
import os
import logging
import yaml

logger = logging.getLogger(__name__)

try:
    from elasticsearch import Elasticsearch
    ES_AVAILABLE = True
except ImportError:
    ES_AVAILABLE = False
    logger.warning("elasticsearch 未安装，请运行: pip install elasticsearch>=8.0.0")


def _load_config() -> dict:
    base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    config_path = os.path.join(base_dir, "config", "elasticsearch_config.yaml")
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f).get("elasticsearch", {})
    except FileNotFoundError:
        logger.warning(f"配置文件未找到: {config_path}，使用默认配置")
        return {"hosts": ["http://localhost:9200"], "index_prefix": "lihong"}


class ElasticsearchClient:
    """Elasticsearch 客户端封装"""

    def __init__(self, config: dict = None):
        if not ES_AVAILABLE:
            raise ImportError("请先安装 elasticsearch: pip install elasticsearch>=8.0.0")
        self.config = config or _load_config()
        self._client = None
        self._connect()

    def _connect(self):
        cfg = self.config
        kwargs = {
            "hosts": cfg.get("hosts", ["http://localhost:9200"]),
            "request_timeout": cfg.get("request_timeout", 30),
            "max_retries": 1,      # 避免启动时大量重试噪音
            "retry_on_timeout": False,
        }
        username = cfg.get("username", "")
        password = cfg.get("password", "")
        if username and password:
            kwargs["basic_auth"] = (username, password)

        # 抑制 urllib3/elastic_transport 连接错误日志（由调用方统一处理）
        import logging as _logging
        _logging.getLogger("elastic_transport.transport").setLevel(_logging.CRITICAL)
        _logging.getLogger("elastic_transport.node_pool").setLevel(_logging.CRITICAL)
        _logging.getLogger("urllib3.connectionpool").setLevel(_logging.CRITICAL)

        self._client = Elasticsearch(**kwargs)
        info = self._client.info()
        logger.info(f"Elasticsearch 连接成功，版本: {info['version']['number']}")

    def get_client(self) -> "Elasticsearch":
        return self._client

    @property
    def index_prefix(self) -> str:
        return self.config.get("index_prefix", "lihong")

    def index_name(self, name: str) -> str:
        return f"{self.index_prefix}:{name}"


_es_client: ElasticsearchClient = None


def get_es_client() -> "ElasticsearchClient":
    """获取 ES 客户端单例"""
    global _es_client
    if _es_client is None:
        _es_client = ElasticsearchClient()
    return _es_client
