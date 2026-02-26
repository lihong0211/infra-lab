# tests/test_performance.py
"""
性能测试
"""
import time
import threading
import statistics
import sys
import os

# 添加项目根目录到路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from src.redis import (
    get_redis,
    RedisDataStructures,
    TransactionManager,
    RateLimiter,
    RateLimitAlgorithm,
)


class PerformanceTest:
    def __init__(self):
        self.redis_client = get_redis()
        self.data_structures = RedisDataStructures(self.redis_client)
        self.transaction_manager = TransactionManager(self.redis_client)
        self.rate_limiter = RateLimiter(self.redis_client)

    def test_pipeline_performance(self, iterations: int = 1000):
        """测试流水线性能"""
        print("测试流水线性能...")

        # 不使用流水线
        start = time.time()
        for i in range(iterations):
            self.redis_client.set(f"test:{i}", f"value:{i}")
        without_pipeline = time.time() - start

        # 使用流水线
        start = time.time()
        with self.redis_client.pipeline() as pipe:
            for i in range(iterations):
                pipe.set(f"pipeline:{i}", f"value:{i}")
            pipe.execute()
        with_pipeline = time.time() - start

        print(f"不使用流水线: {without_pipeline:.3f}秒")
        print(f"使用流水线: {with_pipeline:.3f}秒")
        print(f"性能提升: {without_pipeline/with_pipeline:.1f}倍")

    def test_concurrent_operations(
        self, num_threads: int = 10, operations_per_thread: int = 100
    ):
        """测试并发操作"""
        print(f"测试并发操作 ({num_threads}个线程)...")

        results = []
        lock = threading.Lock()

        def worker(thread_id: int):
            local_results = []
            for i in range(operations_per_thread):
                key = f"concurrent:{thread_id}:{i}"

                # 测试不同操作
                start = time.time()

                # 哈希操作
                self.redis_client.hset(f"hash:{thread_id}", key, i)

                # 集合操作
                self.redis_client.sadd(f"set:{thread_id}", key)

                # 有序集合
                self.redis_client.zadd(f"zset:{thread_id}", {key: i})

                end = time.time()
                local_results.append(end - start)

            with lock:
                results.extend(local_results)

        threads = []
        for i in range(num_threads):
            t = threading.Thread(target=worker, args=(i,))
            threads.append(t)
            t.start()

        for t in threads:
            t.join()

        print(f"总操作数: {len(results)}")
        print(f"平均延迟: {statistics.mean(results)*1000:.2f}毫秒")
        if results:
            print(f"P95延迟: {sorted(results)[int(len(results)*0.95)]*1000:.2f}毫秒")

    def test_rate_limiter_performance(self):
        """测试限流器性能"""
        print("测试限流器性能...")

        key = "test_rate_limit"
        limit = 100
        window = 1000  # 1秒

        allowed = 0
        denied = 0

        start = time.time()
        for i in range(limit * 2):  # 尝试两倍于限制的请求
            result = self.rate_limiter.sliding_window_limit(key, limit, window)
            if result is True:
                allowed += 1
            else:
                denied += 1

        duration = time.time() - start

        print(f"总请求: {allowed + denied}")
        print(f"允许: {allowed}, 拒绝: {denied}")
        print(f"吞吐量: {(allowed + denied) / duration:.0f} 请求/秒")

    def test_data_structure_performance(self):
        """测试数据结构性能"""
        print("测试数据结构性能...")

        test_data = {
            "large_string": "A" * 10000,
            "hash_data": {f"field_{i}": f"value_{i}" for i in range(100)},
            "list_data": [f"item_{i}" for i in range(1000)],
            "set_data": set(f"element_{i}" for i in range(1000)),
        }

        # 测试字符串压缩
        start = time.time()
        self.data_structures.set_with_compression(
            "compressed", test_data["large_string"]
        )
        compress_time = time.time() - start

        start = time.time()
        self.data_structures.get_with_decompression("compressed")
        decompress_time = time.time() - start

        print(f"压缩存储时间: {compress_time*1000:.2f}毫秒")
        print(f"解压缩读取时间: {decompress_time*1000:.2f}毫秒")

        # 测试批量操作
        start = time.time()
        self.data_structures.hash_bulk_operations("bulk_hash", test_data["hash_data"])
        bulk_time = time.time() - start

        print(f"哈希批量操作时间: {bulk_time*1000:.2f}毫秒")

    def run_all_tests(self):
        """运行所有性能测试"""
        print("=" * 50)
        print("开始 Redis 性能测试")
        print("=" * 50)

        self.test_pipeline_performance(1000)
        print()

        self.test_concurrent_operations(5, 100)
        print()

        self.test_rate_limiter_performance()
        print()

        self.test_data_structure_performance()
        print()

        print("=" * 50)
        print("性能测试完成")
        print("=" * 50)


if __name__ == "__main__":
    test = PerformanceTest()
    test.run_all_tests()
