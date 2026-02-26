# src/mongodb/basic_usage.py
"""
MongoDB 基础用法
- 集合 CRUD（插入/查询/更新/删除）
- 查询条件、投影、排序、分页
- 批量操作（bulk_write）
- 索引创建
"""
import time
from typing import Dict, List, Any, Optional
from .client import get_mongo_client, MongoClientManager

COLL = "articles"


class MongoBasicUsage:
    def __init__(self, mgr: MongoClientManager = None):
        self.mgr = mgr or get_mongo_client()
        self.db = self.mgr.get_db()
        self.coll = self.db[COLL]

    def reset(self):
        self.coll.drop()

    # -------- Insert --------
    def insert_one(self, doc: Dict) -> str:
        result = self.coll.insert_one(doc)
        return str(result.inserted_id)

    def insert_many(self, docs: List[Dict]) -> int:
        result = self.coll.insert_many(docs)
        return len(result.inserted_ids)

    # -------- Query --------
    def find_one(self, filter_: Dict, projection: Dict = None) -> Optional[Dict]:
        doc = self.coll.find_one(filter_, projection or {"_id": 0})
        return doc

    def find_many(self, filter_: Dict, sort_field: str = None,
                  sort_order: int = -1, limit: int = 10, skip: int = 0) -> List[Dict]:
        cursor = self.coll.find(filter_, {"_id": 0})
        if sort_field:
            cursor = cursor.sort(sort_field, sort_order)
        return list(cursor.skip(skip).limit(limit))

    def count(self, filter_: Dict = None) -> int:
        return self.coll.count_documents(filter_ or {})

    # -------- Update --------
    def update_one(self, filter_: Dict, update: Dict) -> int:
        result = self.coll.update_one(filter_, {"$set": update})
        return result.modified_count

    def update_many(self, filter_: Dict, update: Dict) -> int:
        result = self.coll.update_many(filter_, {"$set": update})
        return result.modified_count

    def upsert(self, filter_: Dict, doc: Dict) -> Dict:
        result = self.coll.update_one(filter_, {"$set": doc}, upsert=True)
        return {"matched": result.matched_count, "modified": result.modified_count,
                "upserted_id": str(result.upserted_id) if result.upserted_id else None}

    # -------- Delete --------
    def delete_one(self, filter_: Dict) -> int:
        return self.coll.delete_one(filter_).deleted_count

    def delete_many(self, filter_: Dict) -> int:
        return self.coll.delete_many(filter_).deleted_count

    # -------- Index --------
    def create_indexes(self):
        from pymongo import ASCENDING, DESCENDING, TEXT
        self.coll.create_index([("category", ASCENDING)])
        self.coll.create_index([("price", DESCENDING)])
        self.coll.create_index([("title", TEXT), ("content", TEXT)], name="text_search")
        self.coll.create_index([("created_at", DESCENDING)])
        return ["category_asc", "price_desc", "text_search", "created_at_desc"]


def run_basic_demo() -> Dict:
    """MongoDB 基础用法演示（可压测入口）"""
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        m = MongoBasicUsage()
        m.reset()

        # 插入
        docs = [
            {"title": f"MongoDB 实战第{i}章", "category": "database" if i % 2 == 0 else "nosql",
             "price": float(i * 10 + 29.9), "views": i * 100,
             "created_at": f"2026-01-{i:02d}", "tags": ["mongodb", "nosql"]}
            for i in range(1, 11)
        ]
        n = m.insert_many(docs)
        result["steps"].append(f"✓ 批量插入 {n} 条文档")

        m.insert_one({"title": "单条插入示例", "category": "tutorial", "price": 9.9, "views": 0})
        result["steps"].append("✓ 单条插入")

        # 查询
        total = m.count()
        result["steps"].append(f"✓ 总文档数: {total}")

        page1 = m.find_many({"price": {"$gt": 50}}, sort_field="price", limit=3)
        result["steps"].append(f"✓ 条件查询 price>50: {len(page1)} 条")

        one = m.find_one({"category": "database"})
        result["steps"].append(f"✓ find_one: {one.get('title') if one else 'None'}")

        # 更新
        mod = m.update_many({"category": "database"}, {"price": 99.9})
        result["steps"].append(f"✓ 批量更新 price: 影响 {mod} 条")

        upsert_r = m.upsert({"title": "upsert 测试"}, {"title": "upsert 测试", "category": "test", "price": 0.0})
        result["steps"].append(f"✓ Upsert: {upsert_r}")

        # 删除
        deleted = m.delete_one({"category": "tutorial"})
        result["steps"].append(f"✓ 删除 1 条: {deleted}")

        # 索引
        idxs = m.create_indexes()
        result["steps"].append(f"✓ 创建索引: {idxs}")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ MongoDB 未启动，请参考 docker/mongodb/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_basic_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
