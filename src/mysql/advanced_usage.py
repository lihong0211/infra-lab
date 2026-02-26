# src/mysql/advanced_usage.py
"""
MySQL 特色用法
- JSON 列（MySQL 5.7+）
- 全文索引（FULLTEXT）
- 存储过程调用
- ON DUPLICATE KEY UPDATE（upsert）
- EXPLAIN 查询计划
- 窗口函数（MySQL 8.0+）
"""
import time
from typing import Dict, List, Any
from .client import get_mysql_pool, MySQLClientManager


class MySQLAdvancedUsage:
    def __init__(self, mgr: MySQLClientManager = None):
        self.mgr = mgr or get_mysql_pool()

    def json_column_demo(self) -> Dict:
        """JSON 列：存储与查询"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS mysql_products")
            cur.execute("""CREATE TABLE mysql_products(
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(100),
                attrs JSON,
                created_at DATETIME DEFAULT CURRENT_TIMESTAMP
            ) ENGINE=InnoDB""")
            cur.executemany(
                "INSERT INTO mysql_products(name,attrs) VALUES(%s,CAST(%s AS JSON))",
                [
                    ("笔记本A", '{"brand":"Dell","ram":16,"tags":["办公","学习"]}'),
                    ("笔记本B", '{"brand":"Apple","ram":32,"tags":["设计","高端"]}'),
                    ("手机X",   '{"brand":"Xiaomi","ram":8,"tags":["拍照"]}'),
                ]
            )
            cur.execute("""
                SELECT name,
                       attrs->>'$.brand' AS brand,
                       CAST(attrs->>'$.ram' AS UNSIGNED) AS ram
                FROM mysql_products
                WHERE CAST(attrs->>'$.ram' AS UNSIGNED) >= 16
            """)
            rows = [{"name": r[0], "brand": r[1], "ram": r[2]} for r in cur.fetchall()]
            cur.execute("DROP TABLE mysql_products")
        return {"ram_ge_16": rows}

    def fulltext_search(self) -> List[Dict]:
        """全文索引搜索（MATCH...AGAINST）"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS mysql_docs")
            cur.execute("""CREATE TABLE mysql_docs(
                id INT AUTO_INCREMENT PRIMARY KEY,
                title VARCHAR(200),
                body TEXT,
                FULLTEXT idx_ft(title, body)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4""")
            cur.executemany(
                "INSERT INTO mysql_docs(title,body) VALUES(%s,%s)",
                [
                    ("Redis caching guide", "Redis is used for high performance caching and pub sub"),
                    ("MySQL optimization tips", "Optimize MySQL with proper indexes and query tuning"),
                    ("Full text search in MySQL", "MySQL supports full text search with MATCH AGAINST"),
                    ("Database connection pooling", "Connection pool improves throughput and latency"),
                ]
            )
            cur.execute("""
                SELECT id, title,
                       MATCH(title,body) AGAINST(%s IN NATURAL LANGUAGE MODE) AS score
                FROM mysql_docs
                WHERE MATCH(title,body) AGAINST(%s IN NATURAL LANGUAGE MODE)
                ORDER BY score DESC
            """, ("MySQL optimization", "MySQL optimization"))
            rows = [{"id": r[0], "title": r[1], "score": round(float(r[2]),4)} for r in cur.fetchall()]
            cur.execute("DROP TABLE mysql_docs")
        return rows

    def upsert_demo(self) -> Dict:
        """ON DUPLICATE KEY UPDATE（存在则更新，不存在则插入）"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS mysql_counters")
            cur.execute("""CREATE TABLE mysql_counters(
                event_key VARCHAR(100) PRIMARY KEY,
                cnt INT DEFAULT 0,
                updated_at DATETIME DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
            ) ENGINE=InnoDB""")
            events = ["page_view", "click", "page_view", "purchase", "click", "page_view"]
            for e in events:
                cur.execute("""
                    INSERT INTO mysql_counters(event_key, cnt) VALUES(%s, 1)
                    ON DUPLICATE KEY UPDATE cnt=cnt+1
                """, (e,))
            cur.execute("SELECT event_key, cnt FROM mysql_counters ORDER BY cnt DESC")
            rows = {r[0]: r[1] for r in cur.fetchall()}
            cur.execute("DROP TABLE mysql_counters")
        return rows

    def window_function_demo(self) -> List[Dict]:
        """窗口函数（MySQL 8.0+）"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS mysql_sales")
            cur.execute("""CREATE TABLE mysql_sales(
                id INT AUTO_INCREMENT PRIMARY KEY,
                region VARCHAR(20), amount DECIMAL(10,2)
            ) ENGINE=InnoDB""")
            import random; random.seed(1)
            cur.executemany("INSERT INTO mysql_sales(region,amount) VALUES(%s,%s)",
                            [(["华北","华南","华东"][i%3], round(random.uniform(100,1000),2)) for i in range(15)])
            cur.execute("""
                SELECT region, amount,
                       ROW_NUMBER() OVER(PARTITION BY region ORDER BY amount DESC) AS row_num,
                       RANK() OVER(PARTITION BY region ORDER BY amount DESC) AS rnk,
                       SUM(amount) OVER(PARTITION BY region) AS region_total
                FROM mysql_sales
                ORDER BY region, rnk
                LIMIT 9
            """)
            rows = [{"region": r[0], "amount": float(r[1]),
                     "row_num": r[2], "rank": r[3], "region_total": float(r[4])}
                    for r in cur.fetchall()]
            cur.execute("DROP TABLE mysql_sales")
        return rows

    def explain_demo(self) -> Dict:
        """EXPLAIN 分析查询计划"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS mysql_bench")
            cur.execute("""CREATE TABLE mysql_bench(
                id INT AUTO_INCREMENT PRIMARY KEY,
                val INT, tag VARCHAR(20),
                INDEX idx_val(val)
            ) ENGINE=InnoDB""")
            cur.executemany("INSERT INTO mysql_bench(val,tag) VALUES(%s,%s)",
                            [(i, f"tag_{i%10}") for i in range(100)])
            cur.execute("EXPLAIN SELECT * FROM mysql_bench WHERE val BETWEEN 10 AND 50")
            plan = [{"type": r[3], "key": r[5], "rows": r[8]} for r in cur.fetchall()]
            cur.execute("DROP TABLE mysql_bench")
        return {"query_plan": plan}


def run_advanced_demo() -> Dict:
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        m = MySQLAdvancedUsage()

        json_r = m.json_column_demo()
        result["steps"].append(f"✓ JSON列查询: {json_r}")

        fts = m.fulltext_search()
        result["steps"].append(f"✓ 全文搜索: {len(fts)} 条")

        upsert = m.upsert_demo()
        result["steps"].append(f"✓ Upsert 计数: {upsert}")

        window = m.window_function_demo()
        result["steps"].append(f"✓ 窗口函数: {len(window)} 行，示例={window[0] if window else {}}")

        explain = m.explain_demo()
        result["steps"].append(f"✓ EXPLAIN: {explain['query_plan']}")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ MySQL 未启动，请参考 docker/mysql/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_advanced_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
