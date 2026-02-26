# src/redis/leaderboard.py
"""
排行榜系统
"""
import time
import logging
from typing import List, Dict, Optional

logger = logging.getLogger(__name__)


class LeaderboardSystem:
    """高性能排行榜系统"""

    def __init__(self, redis_client):
        self.redis = redis_client

    def update_score(
        self, leaderboard_key: str, user_id: str, score: float, timestamp: float = None
    ):
        """更新分数（带时间戳）"""
        if timestamp is None:
            timestamp = time.time()
        combined_score = score + (1 - timestamp / 10**10)
        self.redis.zadd(leaderboard_key, {user_id: combined_score})

    def get_rank(self, leaderboard_key: str, user_id: str) -> Optional[int]:
        """获取排名（从1开始）"""
        rank = self.redis.zrevrank(leaderboard_key, user_id)
        return rank + 1 if rank is not None else None

    def get_top_n(
        self, leaderboard_key: str, n: int = 10, with_scores: bool = True
    ) -> List:
        """获取前N名"""
        if with_scores:
            return self.redis.zrevrange(leaderboard_key, 0, n - 1, withscores=True)
        return self.redis.zrevrange(leaderboard_key, 0, n - 1)

    def get_user_around(
        self, leaderboard_key: str, user_id: str, range_size: int = 2
    ) -> Dict:
        """获取用户周围的排名"""
        rank = self.get_rank(leaderboard_key, user_id)
        if rank is None:
            return {"user": None, "around": []}
        start = max(0, rank - range_size - 1)
        end = rank + range_size - 1
        results = self.redis.zrevrange(leaderboard_key, start, end, withscores=True)
        return {
            "user": {"id": user_id, "rank": rank},
            "around": [
                {"id": uid, "score": score, "rank": start + i + 1}
                for i, (uid, score) in enumerate(results)
            ],
        }

    def increment_score(
        self, leaderboard_key: str, user_id: str, increment: float = 1
    ) -> float:
        """增加分数"""
        return self.redis.zincrby(leaderboard_key, increment, user_id)

    def get_leaderboard_by_percentile(
        self, leaderboard_key: str, percentile: float
    ) -> List:
        """按百分位获取排行榜"""
        total = self.redis.zcard(leaderboard_key)
        if total == 0:
            return []
        rank = int(total * percentile / 100)
        start = max(0, rank - 5)
        end = min(total - 1, rank + 5)
        return self.redis.zrevrange(leaderboard_key, start, end, withscores=True)

    def seasonal_leaderboard(
        self, base_key: str, season: str, user_id: str, score: float
    ):
        """赛季排行榜"""
        season_key = f"{base_key}:season:{season}"
        self.update_score(season_key, user_id, score)
        total_key = f"{base_key}:all_time"
        self.update_score(total_key, user_id, score)
        history_key = f"user:{user_id}:history"
        self.redis.zadd(history_key, {season: score})
        self.redis.expire(history_key, 86400 * 365)

    def batch_update_scores(self, leaderboard_key: str, scores: Dict[str, float]):
        """批量更新分数"""
        pipeline = self.redis.pipeline()
        for user_id, score in scores.items():
            timestamp = time.time()
            combined_score = score + (1 - timestamp / 10**10)
            pipeline.zadd(leaderboard_key, {user_id: combined_score})
        pipeline.execute()
