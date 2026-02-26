# src/postgresql/ha/replication.py
"""
PostgreSQL 高可用演示（流复制 Streaming Replication）
- 查询 pg_stat_replication（主库复制槽状态）
- 查询 pg_stat_wal_receiver（从库接收状态）
- 写读延迟探针

架构说明：
  生产 PG 通常 1 主 + 1~2 从，使用 Patroni / Pgpool-II 实现自动 Failover。
  本模块演示核心指标查询，配合 docker/postgresql/docker-compose-replication.yml 启动主从。

故障注入：
  docker stop lihong-pg-primary
  -> Patroni 自动提升 standby 为新 Primary（需部署 Patroni）
  -> 手动提升：docker exec lihong-pg-standby pg_ctl promote -D /var/lib/postgresql/data
"""
import time
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)


class PGReplicationHA:
    def __init__(self):
        from ..client import get_pg_pool
        self.mgr = get_pg_pool()

    def server_version(self) -> str:
        with self.mgr.cursor() as cur:
            cur.execute("SELECT version()")
            return cur.fetchone()["version"]

    def replication_status(self) -> Dict:
        """查询主库复制状态（需在主库执行）"""
        with self.mgr.cursor() as cur:
            cur.execute("""
                SELECT client_addr, state, sent_lsn, write_lsn,
                       flush_lsn, replay_lsn, sync_state
                FROM pg_stat_replication
            """)
            rows = cur.fetchall()
        if rows:
            return {"replicas": [dict(r) for r in rows]}
        return {"replicas": [], "note": "无复制连接（单机模式或从库执行）"}

    def connection_pool_stats(self) -> Dict:
        """当前连接统计"""
        with self.mgr.cursor() as cur:
            cur.execute("""
                SELECT count(*) AS total,
                       sum(CASE WHEN state='active' THEN 1 ELSE 0 END) AS active,
                       sum(CASE WHEN state='idle' THEN 1 ELSE 0 END) AS idle
                FROM pg_stat_activity
                WHERE datname = current_database()
            """)
            r = cur.fetchone()
        return dict(r)

    def write_read_probe(self) -> Dict:
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("CREATE TABLE IF NOT EXISTS pg_ha_probe(id SERIAL, ts BIGINT)")
            ts = time.perf_counter()
            cur.execute("INSERT INTO pg_ha_probe(ts) VALUES(%s)", (int(time.time()*1000),))
            write_ms = round((time.perf_counter() - ts) * 1000, 2)
            ts = time.perf_counter()
            cur.execute("SELECT COUNT(*) FROM pg_ha_probe")
            count = cur.fetchone()[0]
            read_ms = round((time.perf_counter() - ts) * 1000, 2)
            cur.execute("DROP TABLE pg_ha_probe")
        return {"write_ms": write_ms, "read_ms": read_ms, "rows": count}


def run_ha_demo() -> Dict:
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        ha = PGReplicationHA()

        ver = ha.server_version()
        result["steps"].append(f"✓ PG 版本: {ver[:40]}")

        rs = ha.replication_status()
        if rs.get("replicas"):
            result["steps"].append(f"✓ 复制状态: {len(rs['replicas'])} 个从库")
        else:
            result["steps"].append(f"⚠ 复制状态: {rs.get('note','无数据')}")

        conn = ha.connection_pool_stats()
        result["steps"].append(f"✓ 连接统计: total={conn.get('total')}, active={conn.get('active')}, idle={conn.get('idle')}")

        probe = ha.write_read_probe()
        result["steps"].append(f"✓ 写读探针: write={probe['write_ms']}ms, read={probe['read_ms']}ms")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ PostgreSQL 未启动，请参考 docker/postgresql/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_ha_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
