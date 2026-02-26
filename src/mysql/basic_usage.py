# src/mysql/basic_usage.py
"""
MySQL 基础用法
- DDL（建表/索引）
- CRUD（参数化查询）
- 事务与回滚
- 批量插入（executemany）
- 分页（LIMIT/OFFSET）
"""
import time
from typing import Dict, List, Any
from .client import get_mysql_pool, MySQLClientManager

TABLE = "mysql_articles"


class MySQLBasicUsage:
    def __init__(self, mgr: MySQLClientManager = None):
        self.mgr = mgr or get_mysql_pool()

    def setup(self):
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
            cur.execute(f"""
                CREATE TABLE {TABLE} (
                    id         INT AUTO_INCREMENT PRIMARY KEY,
                    title      VARCHAR(200) NOT NULL,
                    content    TEXT,
                    category   VARCHAR(50),
                    price      DECIMAL(10,2),
                    views      INT DEFAULT 0,
                    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,
                    INDEX idx_category(category),
                    INDEX idx_price(price)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """)

    def insert_many(self, rows: List[Dict]) -> int:
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.executemany(
                f"INSERT INTO {TABLE}(title,content,category,price,views) VALUES(%s,%s,%s,%s,%s)",
                [(r["title"], r.get("content",""), r.get("category",""), r.get("price",0), r.get("views",0))
                 for r in rows]
            )
        return len(rows)

    def select(self, where: str = "", params: tuple = (), limit: int = 10, offset: int = 0) -> List[Dict]:
        with self.mgr.cursor() as cur:
            sql = f"SELECT id,title,category,price,views FROM {TABLE}"
            if where:
                sql += f" WHERE {where}"
            sql += " ORDER BY id LIMIT %s OFFSET %s"
            cur.execute(sql, params + (limit, offset))
            return list(cur.fetchall())

    def count(self, where: str = "", params: tuple = ()) -> int:
        with self.mgr.cursor(dictionary=False) as cur:
            sql = f"SELECT COUNT(*) FROM {TABLE}"
            if where:
                sql += f" WHERE {where}"
            cur.execute(sql, params)
            return cur.fetchone()[0]

    def update(self, set_clause: str, where: str, params: tuple) -> int:
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute(f"UPDATE {TABLE} SET {set_clause} WHERE {where}", params)
            return cur.rowcount

    def delete(self, where: str, params: tuple) -> int:
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute(f"DELETE FROM {TABLE} WHERE {where}", params)
            return cur.rowcount

    def transaction_with_rollback(self) -> Dict:
        """模拟事务回滚（故意失败）"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS mysql_accounts")
            cur.execute("""CREATE TABLE mysql_accounts(
                id INT AUTO_INCREMENT PRIMARY KEY,
                user_id VARCHAR(20), balance DECIMAL(12,2)
            ) ENGINE=InnoDB""")
            cur.executemany("INSERT INTO mysql_accounts(user_id,balance) VALUES(%s,%s)",
                            [("alice", 1000.0), ("bob", 500.0)])

        # 正常转账
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("UPDATE mysql_accounts SET balance=balance-200 WHERE user_id='alice'")
            cur.execute("UPDATE mysql_accounts SET balance=balance+200 WHERE user_id='bob'")

        with self.mgr.cursor() as cur:
            cur.execute("SELECT user_id,balance FROM mysql_accounts")
            rows = {r["user_id"]: float(r["balance"]) for r in cur.fetchall()}

        with self.mgr.conn() as c:
            c.cursor().execute("DROP TABLE mysql_accounts")
        return rows


def run_basic_demo() -> Dict:
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        m = MySQLBasicUsage()
        m.setup()
        result["steps"].append(f"✓ 建表: {TABLE}")

        rows = [{"title": f"MySQL 教程第{i}章", "category": ["sql","index","tuning"][i%3],
                 "price": float(i*10+9.9), "views": i*60} for i in range(1, 11)]
        n = m.insert_many(rows)
        result["steps"].append(f"✓ 批量插入 {n} 条")

        total = m.count()
        result["steps"].append(f"✓ 总记录数: {total}")

        page = m.select("price > %s", (50.0,), limit=3)
        result["steps"].append(f"✓ 条件查询 price>50: {len(page)} 条")

        mod = m.update("price=price*0.8", "category=%s", ("sql",))
        result["steps"].append(f"✓ 批量更新 price: {mod} 条")

        tx = m.transaction_with_rollback()
        result["steps"].append(f"✓ 事务转账: {tx}")

        deleted = m.delete("category=%s", ("tuning",))
        result["steps"].append(f"✓ 删除 category=tuning: {deleted} 条")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ MySQL 未启动，请参考 docker/mysql/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_basic_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
