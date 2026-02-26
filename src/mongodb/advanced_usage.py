# src/mongodb/advanced_usage.py
"""
MongoDB 特色用法
- 聚合管道（Aggregation Pipeline）
- 事务（Multi-Document Transactions，需副本集）
- TTL 索引（自动过期）
- 数组操作（$push/$pull/$addToSet）
- 嵌套文档查询
- Change Stream 简介（架构说明）
"""
import time
from typing import Dict, List, Any
from .client import get_mongo_client, MongoClientManager

COLL_ORDERS = "orders"
COLL_USERS = "users"
COLL_EVENTS = "events"


class MongoAdvancedUsage:
    def __init__(self, mgr: MongoClientManager = None):
        self.mgr = mgr or get_mongo_client()
        self.db = self.mgr.get_db()

    def _coll(self, name: str):
        return self.db[name]

    # -------- 1. 聚合管道 --------
    def aggregation_pipeline(self) -> List[Dict]:
        """按类别统计订单总金额与平均金额，过滤总额 > 1000"""
        coll = self._coll(COLL_ORDERS)
        coll.drop()
        import random
        random.seed(42)
        coll.insert_many([
            {"order_id": f"ORD{i:04d}", "category": ["electronics", "clothing", "books"][i % 3],
             "amount": float(round(random.uniform(50, 500), 2)),
             "user_id": f"user_{i % 5}", "status": "paid" if i % 4 != 0 else "refunded"}
            for i in range(1, 51)
        ])
        pipeline = [
            {"$match": {"status": "paid"}},
            {"$group": {
                "_id": "$category",
                "total_amount": {"$sum": "$amount"},
                "avg_amount": {"$avg": "$amount"},
                "order_count": {"$sum": 1},
            }},
            {"$match": {"total_amount": {"$gt": 1000}}},
            {"$sort": {"total_amount": -1}},
            {"$project": {
                "category": "$_id", "_id": 0,
                "total_amount": {"$round": ["$total_amount", 2]},
                "avg_amount": {"$round": ["$avg_amount", 2]},
                "order_count": 1,
            }},
        ]
        return list(coll.aggregate(pipeline))

    def lookup_pipeline(self) -> List[Dict]:
        """$lookup 关联查询（类似 SQL JOIN）"""
        users = self._coll(COLL_USERS)
        orders = self._coll(COLL_ORDERS)
        users.drop()
        users.insert_many([
            {"user_id": f"user_{i}", "name": f"用户{i}", "level": ["bronze", "silver", "gold"][i % 3]}
            for i in range(5)
        ])
        pipeline = [
            {"$limit": 5},
            {"$lookup": {
                "from": COLL_USERS,
                "localField": "user_id",
                "foreignField": "user_id",
                "as": "user_info",
            }},
            {"$unwind": {"path": "$user_info", "preserveNullAndEmptyArrays": True}},
            {"$project": {
                "_id": 0, "order_id": 1, "amount": 1,
                "user_name": "$user_info.name",
                "user_level": "$user_info.level",
            }},
        ]
        return list(orders.aggregate(pipeline))

    # -------- 2. 数组操作 --------
    def array_operations(self) -> Dict:
        """数组字段的增删改操作"""
        coll = self._coll("tags_demo")
        coll.drop()
        coll.insert_one({"item": "notebook", "tags": ["文具", "办公"], "scores": [85, 90, 78]})

        coll.update_one({"item": "notebook"}, {"$push": {"tags": "学习"}})
        coll.update_one({"item": "notebook"}, {"$addToSet": {"tags": "办公"}})  # 不重复添加
        coll.update_one({"item": "notebook"}, {"$pull": {"tags": "学习"}})
        coll.update_one({"item": "notebook"}, {
            "$push": {"scores": {"$each": [95, 88], "$sort": -1, "$slice": 3}}
        })
        doc = coll.find_one({"item": "notebook"}, {"_id": 0})
        return doc or {}

    # -------- 3. TTL 索引 --------
    def ttl_index_demo(self) -> Dict:
        """TTL 索引：文档到期自动删除（演示创建）"""
        from pymongo import ASCENDING
        coll = self._coll(COLL_EVENTS)
        coll.drop()
        coll.create_index([("expire_at", ASCENDING)], expireAfterSeconds=0)
        import datetime
        coll.insert_one({
            "event": "user_login",
            "user_id": "user_1",
            "expire_at": datetime.datetime.utcnow() + datetime.timedelta(seconds=60),
        })
        count = coll.count_documents({})
        return {"ttl_index": "expire_at (expireAfterSeconds=0)", "current_docs": count,
                "note": "文档将在 expire_at 时间点自动删除（由 MongoDB 后台线程执行，精度约 60s）"}

    # -------- 4. 嵌套文档查询 --------
    def nested_query_demo(self) -> List[Dict]:
        """嵌套文档与数组元素查询"""
        coll = self._coll("products")
        coll.drop()
        coll.insert_many([
            {"name": f"商品{i}", "spec": {"color": ["red", "blue"][i % 2], "size": ["S", "M", "L"][i % 3]},
             "reviews": [{"rating": r, "comment": f"评论{r}"} for r in range(3, 6)]}
            for i in range(1, 6)
        ])
        # 查询颜色为 red 且有评分>=4的评论
        return list(coll.find(
            {"spec.color": "red", "reviews.rating": {"$gte": 4}},
            {"_id": 0, "name": 1, "spec": 1}
        ).limit(3))


def run_advanced_demo() -> Dict:
    """MongoDB 特色用法演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        m = MongoAdvancedUsage()

        agg = m.aggregation_pipeline()
        result["steps"].append(f"✓ 聚合管道: {len(agg)} 个类别，示例={agg[0] if agg else {}}")

        lookup = m.lookup_pipeline()
        result["steps"].append(f"✓ $lookup 关联: {len(lookup)} 条，示例={lookup[0] if lookup else {}}")

        arr = m.array_operations()
        result["steps"].append(f"✓ 数组操作: tags={arr.get('tags')}, scores={arr.get('scores')}")

        ttl = m.ttl_index_demo()
        result["steps"].append(f"✓ TTL索引: {ttl['ttl_index']}，当前文档={ttl['current_docs']}")

        nested = m.nested_query_demo()
        result["steps"].append(f"✓ 嵌套查询: {len(nested)} 条")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ MongoDB 未启动，请参考 docker/mongodb/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_advanced_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
