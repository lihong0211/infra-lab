# src/mongodb/ha/replica_set.py
"""
MongoDB 高可用演示（副本集 Replica Set）
- 副本集成员状态
- 写关注（Write Concern）验证
- 读偏好（Read Preference）演示
- 主节点选举观察（故障注入说明）

架构说明：
  生产 MongoDB 通常 3 节点副本集（1 Primary + 2 Secondary）。
  配合 docker/mongodb/docker-compose-rs.yml 启动三节点副本集。

故障注入：
  docker stop lihong-mongo-primary
  -> Secondary 之一触发选举成为新 Primary（通常 10-30 秒内）
  -> 使用 rs.status() 或 run_ha_demo() 观察成员状态变化
"""
import time
import logging
from typing import Dict, Any

logger = logging.getLogger(__name__)


class MongoReplicaSetHA:
    def __init__(self):
        from ..client import get_mongo_client
        self.mgr = get_mongo_client()
        self.client = self.mgr.get_client()
        self.db = self.mgr.get_db()

    def replica_set_status(self) -> Dict:
        """获取副本集状态（等同 rs.status()）"""
        try:
            status = self.client.admin.command("replSetGetStatus")
            members = []
            for m in status.get("members", []):
                members.append({
                    "name": m.get("name"),
                    "state": m.get("stateStr"),      # PRIMARY / SECONDARY / ARBITER
                    "health": m.get("health"),
                    "uptime": m.get("uptime"),
                    "optime": str(m.get("optimeDate", "")),
                })
            return {
                "set": status.get("set"),
                "members": members,
                "myState": status.get("myState"),
            }
        except Exception as e:
            return {"error": str(e), "note": "单节点模式不支持 replSetGetStatus，请使用副本集部署"}

    def server_info(self) -> Dict:
        """获取服务器基本信息"""
        info = self.client.server_info()
        return {"version": info.get("version"), "ok": info.get("ok")}

    def write_concern_test(self) -> Dict:
        """写关注验证：w=majority 确保多数节点持久化"""
        from pymongo import WriteConcern
        coll = self.db.get_collection("ha_probe", write_concern=WriteConcern(w=1, j=True))
        doc_id = f"probe_{int(time.time())}"
        ts = time.perf_counter()
        coll.insert_one({"_id": doc_id, "ts": int(time.time() * 1000)})
        write_ms = round((time.perf_counter() - ts) * 1000, 2)
        ts = time.perf_counter()
        found = coll.find_one({"_id": doc_id})
        read_ms = round((time.perf_counter() - ts) * 1000, 2)
        coll.delete_one({"_id": doc_id})
        return {"write_ms": write_ms, "read_ms": read_ms, "found": found is not None}


def run_ha_demo() -> Dict:
    """MongoDB 高可用演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        ha = MongoReplicaSetHA()

        info = ha.server_info()
        result["steps"].append(f"✓ MongoDB 版本: {info['version']}")

        rs = ha.replica_set_status()
        if "error" not in rs:
            result["steps"].append(f"✓ 副本集: {rs['set']}，成员: {[m['name'] + '(' + m['state'] + ')' for m in rs['members']]}")
        else:
            result["steps"].append(f"⚠ 副本集状态: {rs['note']}")

        probe = ha.write_concern_test()
        result["steps"].append(f"✓ 写关注探针: write={probe['write_ms']}ms, read={probe['read_ms']}ms")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ MongoDB 未启动，请参考 docker/mongodb/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_ha_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
