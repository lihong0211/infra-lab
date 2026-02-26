# src/mysql/client.py
"""MySQL 连接管理（mysql-connector-python + 连接池）"""
import os
import logging
import yaml
from contextlib import contextmanager

logger = logging.getLogger(__name__)

try:
    import mysql.connector
    from mysql.connector import pooling
    MYSQL_AVAILABLE = True
except ImportError:
    MYSQL_AVAILABLE = False
    logger.warning("mysql-connector-python 未安装，请运行: pip install mysql-connector-python>=8.0.0")


def _load_config() -> dict:
    base = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = os.path.join(base, "config", "mysql_config.yaml")
    try:
        with open(path) as f:
            return yaml.safe_load(f).get("mysql", {})
    except FileNotFoundError:
        return {"host": "localhost", "port": 3306, "database": "lihong_demo",
                "user": "lihong", "password": "lihong123"}


class MySQLClientManager:
    def __init__(self, config: dict = None):
        if not MYSQL_AVAILABLE:
            raise ImportError("请先安装 mysql-connector-python: pip install mysql-connector-python>=8.0.0")
        self.config = config or _load_config()
        self._pool = None
        self._connect()

    def _connect(self):
        c = self.config
        self._pool = pooling.MySQLConnectionPool(
            pool_name="lihong_pool",
            pool_size=c.get("pool_size", 10),
            host=c["host"],
            port=c.get("port", 3306),
            database=c.get("database", "lihong_demo"),
            user=c["user"],
            password=c["password"],
            charset=c.get("charset", "utf8mb4"),
            connection_timeout=c.get("connect_timeout", 5),
            autocommit=False,
        )
        conn = self._pool.get_connection()
        conn.cursor().execute("SELECT 1")
        conn.close()
        logger.info("MySQL 连接成功")

    @contextmanager
    def conn(self):
        c = self._pool.get_connection()
        try:
            yield c
            c.commit()
        except Exception:
            c.rollback()
            raise
        finally:
            c.close()

    @contextmanager
    def cursor(self, dictionary: bool = True):
        with self.conn() as c:
            cur = c.cursor(dictionary=dictionary)
            yield cur


_mgr: MySQLClientManager = None


def get_mysql_pool() -> MySQLClientManager:
    global _mgr
    if _mgr is None:
        _mgr = MySQLClientManager()
    return _mgr
