# src/mongodb/client.py
"""MongoDB 连接与配置管理"""
import os
import logging
import yaml

logger = logging.getLogger(__name__)

try:
    from pymongo import MongoClient
    from pymongo.errors import ConnectionFailure, ServerSelectionTimeoutError
    MONGO_AVAILABLE = True
except ImportError:
    MONGO_AVAILABLE = False
    logger.warning("pymongo 未安装，请运行: pip install pymongo>=4.0.0")


def _load_config() -> dict:
    base = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = os.path.join(base, "config", "mongodb_config.yaml")
    try:
        with open(path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f).get("mongodb", {})
    except FileNotFoundError:
        return {"host": "localhost", "port": 27017, "database": "lihong_demo"}


class MongoClientManager:
    def __init__(self, config: dict = None):
        if not MONGO_AVAILABLE:
            raise ImportError("请先安装 pymongo: pip install pymongo>=4.0.0")
        self.config = config or _load_config()
        self._client: MongoClient = None
        self._connect()

    def _build_uri(self) -> str:
        cfg = self.config
        rs_cfg = cfg.get("replica_set", {})
        if rs_cfg.get("enabled"):
            hosts = ",".join(rs_cfg.get("hosts", ["localhost:27017"]))
            rs_name = rs_cfg.get("name", "rs0")
            user = cfg.get("username", "")
            pwd = cfg.get("password", "")
            auth = f"{user}:{pwd}@" if user and pwd else ""
            return f"mongodb://{auth}{hosts}/?replicaSet={rs_name}"
        host = cfg.get("host", "localhost")
        port = cfg.get("port", 27017)
        user = cfg.get("username", "")
        pwd = cfg.get("password", "")
        auth = f"{user}:{pwd}@" if user and pwd else ""
        return f"mongodb://{auth}{host}:{port}/"

    def _connect(self):
        cfg = self.config
        uri = self._build_uri()
        self._client = MongoClient(
            uri,
            serverSelectionTimeoutMS=cfg.get("server_selection_timeout_ms", 5000),
            connectTimeoutMS=cfg.get("connect_timeout_ms", 5000),
            maxPoolSize=cfg.get("max_pool_size", 20),
        )
        self._client.admin.command("ping")
        logger.info("MongoDB 连接成功")

    def get_db(self, db_name: str = None):
        return self._client[db_name or self.config.get("database", "lihong_demo")]

    def get_client(self) -> "MongoClient":
        return self._client


_manager: MongoClientManager = None


def get_mongo_client() -> MongoClientManager:
    global _manager
    if _manager is None:
        _manager = MongoClientManager()
    return _manager
