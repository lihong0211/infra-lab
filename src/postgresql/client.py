# src/postgresql/client.py
"""PostgreSQL 连接管理（psycopg2 + 连接池）"""
import os
import logging
import yaml
from contextlib import contextmanager

logger = logging.getLogger(__name__)

try:
    import psycopg2
    from psycopg2 import pool as pg_pool
    from psycopg2.extras import RealDictCursor
    PG_AVAILABLE = True
except ImportError:
    PG_AVAILABLE = False
    logger.warning("psycopg2 未安装，请运行: pip install psycopg2-binary>=2.9.0")


def _load_config() -> dict:
    base = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    path = os.path.join(base, "config", "postgresql_config.yaml")
    try:
        with open(path) as f:
            return yaml.safe_load(f).get("postgresql", {})
    except FileNotFoundError:
        return {"host": "localhost", "port": 5432, "database": "lihong_demo",
                "user": "lihong", "password": "lihong123"}


class PGClientManager:
    def __init__(self, config: dict = None):
        if not PG_AVAILABLE:
            raise ImportError("请先安装 psycopg2-binary: pip install psycopg2-binary>=2.9.0")
        self.config = config or _load_config()
        self._pool = None
        self._connect()

    def _dsn(self) -> str:
        c = self.config
        return (f"host={c['host']} port={c['port']} dbname={c['database']} "
                f"user={c['user']} password={c['password']} "
                f"connect_timeout={c.get('connect_timeout', 5)}")

    def _connect(self):
        c = self.config
        self._pool = pg_pool.ThreadedConnectionPool(
            minconn=c.get("min_connections", 2),
            maxconn=c.get("max_connections", 20),
            dsn=self._dsn(),
        )
        with self.conn() as conn:
            conn.cursor().execute("SELECT 1")
        logger.info("PostgreSQL 连接成功")

    @contextmanager
    def conn(self):
        """从连接池借用连接，自动归还"""
        c = self._pool.getconn()
        try:
            yield c
            c.commit()
        except Exception:
            c.rollback()
            raise
        finally:
            self._pool.putconn(c)

    @contextmanager
    def cursor(self, dict_row: bool = True):
        with self.conn() as c:
            factory = RealDictCursor if dict_row else None
            cur = c.cursor(cursor_factory=factory)
            yield cur


_mgr: PGClientManager = None


def get_pg_pool() -> PGClientManager:
    global _mgr
    if _mgr is None:
        _mgr = PGClientManager()
    return _mgr
