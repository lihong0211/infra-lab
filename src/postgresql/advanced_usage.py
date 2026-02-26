# src/postgresql/advanced_usage.py
"""
PostgreSQL 特色用法
- JSONB 列存储与查询（@>、->>、GIN 索引）
- 窗口函数（ROW_NUMBER / RANK / LAG）
- CTE（公用表表达式）
- COPY 批量导入
- 全文搜索（tsvector / tsquery）
- LISTEN / NOTIFY 事件
"""
import time
import io
import csv
from typing import Dict, List, Any
from .client import get_pg_pool, PGClientManager


class PGAdvancedUsage:
    def __init__(self, mgr: PGClientManager = None):
        self.mgr = mgr or get_pg_pool()

    def jsonb_demo(self) -> Dict:
        """JSONB 列：灵活存储 + 高效查询"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS pg_products")
            cur.execute("""CREATE TABLE pg_products(
                id SERIAL PRIMARY KEY, name VARCHAR(100),
                attrs JSONB, created_at TIMESTAMP DEFAULT NOW())""")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_pg_products_attrs ON pg_products USING GIN(attrs)")
            data = [
                ("笔记本A", '{"brand":"Dell","ram":16,"color":"black","tags":["办公","学习"]}'),
                ("笔记本B", '{"brand":"Apple","ram":32,"color":"silver","tags":["设计","高端"]}'),
                ("手机X",   '{"brand":"Xiaomi","ram":8,"color":"blue","tags":["拍照","游戏"]}'),
            ]
            cur.executemany("INSERT INTO pg_products(name,attrs) VALUES(%s,%s::jsonb)", data)
            # @> 包含查询
            cur.execute("SELECT name, attrs->>'brand' AS brand, (attrs->>'ram')::int AS ram "
                        "FROM pg_products WHERE attrs @> '{\"tags\":[\"办公\"]}' ")
            rows = cur.fetchall()
            cur.execute("DROP TABLE pg_products")
        return {"含「办公」标签的产品": [{"name": r[0], "brand": r[1], "ram": r[2]} for r in rows]}

    def window_function_demo(self) -> List[Dict]:
        """窗口函数：ROW_NUMBER / RANK / LAG"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS pg_sales")
            cur.execute("CREATE TABLE pg_sales(id SERIAL PRIMARY KEY, region VARCHAR(20), amount NUMERIC(10,2))")
            import random; random.seed(1)
            cur.executemany("INSERT INTO pg_sales(region,amount) VALUES(%s,%s)",
                            [(["华北","华南","华东"][i%3], round(random.uniform(100,1000),2)) for i in range(20)])
            cur.execute("""
                SELECT region, amount,
                       ROW_NUMBER() OVER(PARTITION BY region ORDER BY amount DESC) AS row_num,
                       RANK()       OVER(PARTITION BY region ORDER BY amount DESC) AS rank,
                       LAG(amount)  OVER(PARTITION BY region ORDER BY amount DESC) AS prev_amount,
                       SUM(amount)  OVER(PARTITION BY region) AS region_total
                FROM pg_sales
                ORDER BY region, rank
                LIMIT 9
            """)
            rows = [{"region": r[0], "amount": float(r[1]), "row_num": r[2],
                     "rank": r[3], "prev": float(r[4]) if r[4] else None,
                     "region_total": float(r[5])} for r in cur.fetchall()]
            cur.execute("DROP TABLE pg_sales")
        return rows

    def cte_demo(self) -> List[Dict]:
        """CTE + 递归：生成组织层级"""
        with self.mgr.cursor() as cur:
            cur.execute("""
                WITH RECURSIVE org(id, name, parent_id, depth, path) AS (
                    SELECT 1, '总公司', NULL, 0, '总公司'
                    UNION ALL
                    SELECT v.id, v.name, v.parent_id, o.depth+1, o.path||' > '||v.name
                    FROM (VALUES
                        (2,'华北区',1),(3,'华南区',1),(4,'北京办',2),(5,'天津办',2),(6,'广州办',3)
                    ) AS v(id,name,parent_id)
                    JOIN org o ON v.parent_id = o.id
                )
                SELECT id, name, depth, path FROM org ORDER BY id
            """)
            return [{"id": r[0], "name": r[1], "depth": r[2], "path": r[3]} for r in cur.fetchall()]

    def copy_bulk_import(self, n: int = 1000) -> Dict:
        """COPY 命令批量导入（比 INSERT 快 10-100x）"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS pg_bulk")
            cur.execute("CREATE TABLE pg_bulk(id INT, val TEXT, score FLOAT)")
            buf = io.StringIO()
            writer = csv.writer(buf)
            for i in range(n):
                writer.writerow([i, f"value_{i}", round(i * 1.5, 2)])
            buf.seek(0)
            ts = time.perf_counter()
            cur.copy_from(buf, "pg_bulk", sep=",", columns=("id","val","score"))
            elapsed = round((time.perf_counter() - ts) * 1000, 2)
            cur.execute("SELECT COUNT(*) FROM pg_bulk")
            count = cur.fetchone()[0]
            cur.execute("DROP TABLE pg_bulk")
        return {"rows_imported": count, "copy_ms": elapsed, "qps": round(count / elapsed * 1000)}

    def full_text_search(self) -> List[Dict]:
        """全文搜索（tsvector + tsquery + GIN 索引）"""
        with self.mgr.conn() as c:
            cur = c.cursor()
            cur.execute("DROP TABLE IF EXISTS pg_docs")
            cur.execute("""CREATE TABLE pg_docs(
                id SERIAL, title TEXT, body TEXT,
                tsv TSVECTOR GENERATED ALWAYS AS (
                    to_tsvector('english', coalesce(title,'') || ' ' || coalesce(body,''))
                ) STORED)""")
            cur.execute("CREATE INDEX IF NOT EXISTS idx_pg_docs_tsv ON pg_docs USING GIN(tsv)")
            cur.executemany("INSERT INTO pg_docs(title,body) VALUES(%s,%s)", [
                ("Redis caching strategies", "Redis is used for high performance caching"),
                ("PostgreSQL full text search", "PostgreSQL supports powerful full text search"),
                ("Kafka streaming platform", "Kafka is a distributed streaming platform"),
                ("Database optimization tips", "Optimize your database queries with indexes"),
            ])
            cur.execute("""
                SELECT id, title, ts_rank(tsv, q) AS rank
                FROM pg_docs, to_tsquery('english','full & text | caching') q
                WHERE tsv @@ q
                ORDER BY rank DESC
            """)
            rows = [{"id": r[0], "title": r[1], "rank": round(float(r[2]),4)} for r in cur.fetchall()]
            cur.execute("DROP TABLE pg_docs")
        return rows


def run_advanced_demo() -> Dict:
    start = time.perf_counter()
    result: Dict[str, Any] = {"steps": [], "error": None}
    try:
        pg = PGAdvancedUsage()

        jsonb = pg.jsonb_demo()
        result["steps"].append(f"✓ JSONB 查询: {jsonb}")

        window = pg.window_function_demo()
        result["steps"].append(f"✓ 窗口函数: {len(window)} 行，示例={window[0] if window else {}}")

        cte = pg.cte_demo()
        result["steps"].append(f"✓ 递归CTE: {len(cte)} 节点，示例={cte[-1]['path']}")

        bulk = pg.copy_bulk_import(1000)
        result["steps"].append(f"✓ COPY 批量导入: {bulk['rows_imported']} 行，{bulk['copy_ms']}ms，≈{bulk['qps']} rows/s")

        fts = pg.full_text_search()
        result["steps"].append(f"✓ 全文搜索: {len(fts)} 条，top={fts[0]['title'] if fts else 'N/A'}")

    except Exception as e:
        result["error"] = str(e)
        result["steps"].append("⚠ PostgreSQL 未启动，请参考 docker/postgresql/docker-compose.yml 启动")
    finally:
        result["latency_ms"] = round((time.perf_counter() - start) * 1000, 2)
    return result


if __name__ == "__main__":
    r = run_advanced_demo()
    for s in r["steps"]: print(s)
    if r["error"]: print(f"✗ {r['error']}")
    print(f"耗时: {r['latency_ms']} ms")
