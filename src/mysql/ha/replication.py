# src/mysql/ha/replication.py
"""
MySQL 高可用演示（主从复制 + 读写分离）
- SHOW REPLICA STATUS（从库延迟）
- SHOW MASTER STATUS（Binlog 位点）
- 连接池状态

架构说明：
  生产 MySQL 通常 1 主 + 1~2 从，配合 ProxySQL / MaxScale 做读写分离。
  配合 docker/mysql/docker-compose-replication.yml 启动主从。

故障注入：
  docker stop lihong-mysql-master
  -> 手动提升从库：STOP REPLICA; RESET REPLICA ALL;
"""
import time
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)


class MySQLReplicationHA:
    def __init__(self):
        from ..client import get_mysql_pool
        self.mgr = get_mysql_pool()

    def server_info(self) -> Dict:
        with self.mgr.cursor(dictionary=False) as cur:
            cur.execute("SELECT @@version, @@hostname")
            r = cur.fetchone()
        return {"version": r[0], "hostname": r[1]}

    def master_status(self) -> Dict:
        """主库 Binlog 位点"""
        with self.mgr.cursor(dictionary=False) as cur:
            cur.execute("SHOW MASTER STATUS")
            r = cur.fetchone()
        if r:
            return {"file": r[0], "position": r[1], "binlog_do_db": r[2]}
        return {"note": "Binlog 未启用或非主库"}

    def replica_status(self) -> Dict:
        """从库复制状态（需在从库执行）"""
        with self.mgr.cursor() as cur:
            try:
                cur.execute("SHOW REPLICA STATUS")
                r = cur.fetchone()
                if r:
                    return {
                        "io_running": r.get("Replica_IO_Running"),
                        "sql_running": r.get("Replica_SQL_Running"),
                        "seconds_behind": r.get("Seconds_Behind_Source"),
                        "master_host": r.get("Source_Host"),
                    }
            except Exception:
                pass
        return {"note": "非从库或复制未配置"}

    def connection_stats(self) -> Dict:
        with self.mgr.cursor(dictionary=False) as cur:
            cur.execute("SHOW STATUS LIKE 'Threads_connected'")
            r = cur.fetchone()
            cur.execute("SHOW VARIABLES LIKE 'max_connections'")
            m = cur.fetchone()
        return {"threads_connected": r[1] if r else 0, "max_connections": m[1] if m else 0}

    def write_read_probe(self) -> Dict:
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS mysql_ha_probe")
            cur.execute("CREATE TABLE mysql_ha_probe(id INT AUTO_INCREMENT PRIMARY KEY, ts BIGINT) ENGINE=InnoDB")
            ts = time.perf_counter()
            cur.execute("INSERT INTO mysql_ha_probe(ts) VALUES(%s)", (int(time.time()*1000),))
            write_ms = round((time.perf_counter() - ts) * 1000, 2)
            ts = time.perf_counter()
            cur.execute("SELECT COUNT(*) FROM mysql_ha_probe")
            count = cur.fetchone()[0]
            read_ms = round((time.perf_counter() - ts) * 1000, 2)
            cur.execute("DROP TABLE mysql_ha_probe")
        return {"write_ms": write_ms, "read_ms": read_ms, "rows": count}


def run_ha_demo() -> Dict:
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        ha = MySQLReplicationHA()
        info = ha.server_info()
        result["steps"].append(f"✓ MySQL 版本: {info['version']}")

        master = ha.master_status()
        result["steps"].append(f"✓ 主库状态: {master}")

        replica = ha.replica_status()
        result["steps"].append(f"✓ 从库状态: {replica}")

        conn = ha.connection_stats()
        result["steps"].append(f"✓ 连接数: {conn['threads_connected']}/{conn['max_connections']}")

        probe = ha.write_read_probe()
        result["steps"].append(f"✓ 写读探针: write={probe['write_ms']}ms, read={probe['read_ms']}ms")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ MySQL 未启动，请参考 docker/mysql/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_ha_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
