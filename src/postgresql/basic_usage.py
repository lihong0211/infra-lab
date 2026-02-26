# src/postgresql/basic_usage.py
"""
PostgreSQL 基础用法
- DDL（建表/删表）
- CRUD（INSERT/SELECT/UPDATE/DELETE）
- 参数化查询（防 SQL 注入）
- 事务控制
- 分页查询（LIMIT/OFFSET）
"""
import time
from typing import Dict, List, Any
from .client import get_pg_pool, PGClientManager

TABLE = "pg_articles"


class PGBasicUsage:
    def __init__(self, mgr: PGClientManager = None):
        self.mgr = mgr or get_pg_pool()

    def setup(self):
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
            cur.execute(f"""
                CREATE TABLE {TABLE} (
                    id          SERIAL PRIMARY KEY,
                    title       VARCHAR(200) NOT NULL,
                    content     TEXT,
                    category    VARCHAR(50),
                    price       NUMERIC(10,2),
                    views       INTEGER DEFAULT 0,
                    created_at  TIMESTAMP DEFAULT NOW()
                )
            """)
            cur.execute(f"CREATE INDEX IF NOT EXISTS idx_{TABLE}_category ON {TABLE}(category)")
            cur.execute(f"CREATE INDEX IF NOT EXISTS idx_{TABLE}_price ON {TABLE}(price)")

    def insert_many(self, rows: List[Dict]) -> int:
        with self.mgr.conn() as c:
            cur = c.cursor()
            for r in rows:
                cur.execute(
                    f"INSERT INTO {TABLE}(title,content,category,price,views) VALUES(%s,%s,%s,%s,%s)",
                    (r["title"], r.get("content",""), r.get("category",""), r.get("price",0), r.get("views",0))
                )
        return len(rows)

    def select(self, where: str = "", params: tuple = (), limit: int = 10, offset: int = 0) -> List[Dict]:
        with self.mgr.cursor() as cur:
            sql = f"SELECT id,title,category,price,views FROM {TABLE}"
            if where:
                sql += f" WHERE {where}"
            sql += f" ORDER BY id LIMIT %s OFFSET %s"
            cur.execute(sql, params + (limit, offset))
            return [dict(r) for r in cur.fetchall()]

    def count(self, where: str = "", params: tuple = ()) -> int:
        with self.mgr.cursor() as cur:
            sql = f"SELECT COUNT(*) AS n FROM {TABLE}"
            if where:
                sql += f" WHERE {where}"
            cur.execute(sql, params)
            return cur.fetchone()["n"]

    def update(self, where: str, set_clause: str, params: tuple) -> int:
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute(f"UPDATE {TABLE} SET {set_clause} WHERE {where}", params)
            return cur.rowcount

    def delete(self, where: str, params: tuple) -> int:
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute(f"DELETE FROM {TABLE} WHERE {where}", params)
            return cur.rowcount

    def transaction_example(self) -> Dict:
        """事务示例：转账（原子性保证）"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute(f"DROP TABLE IF EXISTS pg_accounts")
            cur.execute("""CREATE TABLE pg_accounts(
                id SERIAL PRIMARY KEY, user_id VARCHAR(20), balance NUMERIC(12,2))""")
            cur.execute("INSERT INTO pg_accounts(user_id,balance) VALUES(%s,%s),(%s,%s)",
                        ("alice", 1000.0, "bob", 500.0))
            # 转账 200 元
            cur.execute("UPDATE pg_accounts SET balance=balance-200 WHERE user_id='alice'")
            cur.execute("UPDATE pg_accounts SET balance=balance+200 WHERE user_id='bob'")
            cur.execute("SELECT user_id,balance FROM pg_accounts ORDER BY user_id")
            rows = cur.fetchall()
            cur.execute("DROP TABLE pg_accounts")
        return {r[0]: float(r[1]) for r in rows}


def run_basic_demo() -> Dict:
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        pg = PGBasicUsage()
        pg.setup()
        result["steps"].append(f"✓ 建表并创建索引: {TABLE}")

        rows = [{"title": f"PG 教程第{i}章", "category": ["database","sql","perf"][i%3],
                 "price": float(i*10+9.9), "views": i*50} for i in range(1, 11)]
        n = pg.insert_many(rows)
        result["steps"].append(f"✓ 插入 {n} 条记录")

        total = pg.count()
        result["steps"].append(f"✓ 总记录数: {total}")

        page = pg.select("price > %s", (50.0,), limit=3)
        result["steps"].append(f"✓ 条件查询 price>50: {len(page)} 条，示例={page[0] if page else {}}")

        mod = pg.update("category=%s", "price=price*0.9", ("database","database"))
        result["steps"].append(f"✓ 批量打折更新: {mod} 条")

        tx = pg.transaction_example()
        result["steps"].append(f"✓ 事务转账: {tx}")

        deleted = pg.delete("category=%s", ("perf",))
        result["steps"].append(f"✓ 删除 category=perf: {deleted} 条")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ PostgreSQL 未启动，请参考 docker/postgresql/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_basic_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
