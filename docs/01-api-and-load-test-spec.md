# 统一接口规范与压测指标

与 [00-tutorial-index.md](00-tutorial-index.md) 配套：所有「可压测接口」的调用方式与压测指标定义。

---

## 1. 统一入口形态（当前阶段）

- **当前**：CLI 入口，通过模块 `__main__` 或 `python -c` 直接调用。
- **约定**：
  - 每个可压测能力对应一个**函数入口**（`run_basic_demo()` / `run_advanced_demo()` / `run_ha_demo()`）。
  - 入口**无交互**（无 `input()`、无长时间阻塞等待用户），可被脚本/工具反复调用。
  - 入口**返回结构化 dict**，包含 `steps`、`latency_ms`、`error` 字段，便于程序化断言。

### 1.1 当前 CLI 可压测入口（按组件 × 用法）

| 组件 | 用法 | 函数入口 | CLI 调用示例 |
|------|------|----------|--------------|
| Redis | 基础 | `main.data_structures()` 等 | `python -c "from main import data_structures; data_structures()"` |
| Redis | 特色 | `src.redis.run_all_scenarios()` | `python -m src.redis.stream_usage` |
| Redis | 高可用 | `src.redis.ha.run_sentinel_demo()` | `python -m src.redis.ha.sentinel` |
| Elasticsearch | 基础 | `src.elasticsearch.run_basic_demo()` | `python -m src.elasticsearch.basic_usage` |
| Elasticsearch | 特色 | `src.elasticsearch.run_advanced_demo()` | `python -m src.elasticsearch.advanced_usage` |
| Elasticsearch | 高可用 | `src.elasticsearch.ha.run_ha_demo()` | `python -m src.elasticsearch.ha.cluster` |
| Kafka | 基础 | `src.kafka.run_basic_demo()` | `python -m src.kafka.basic_usage` |
| Kafka | 特色 | `src.kafka.run_advanced_demo()` | `python -m src.kafka.advanced_usage` |
| Kafka | 高可用 | `src.kafka.ha.run_ha_demo()` | `python -m src.kafka.ha.cluster` |
| MongoDB | 基础 | `src.mongodb.run_basic_demo()` | `python -m src.mongodb.basic_usage` |
| MongoDB | 特色 | `src.mongodb.run_advanced_demo()` | `python -m src.mongodb.advanced_usage` |
| MongoDB | 高可用 | `src.mongodb.ha.run_ha_demo()` | `python -m src.mongodb.ha.replica_set` |
| PostgreSQL | 基础 | `src.postgresql.run_basic_demo()` | `python -m src.postgresql.basic_usage` |
| PostgreSQL | 特色 | `src.postgresql.run_advanced_demo()` | `python -m src.postgresql.advanced_usage` |
| PostgreSQL | 高可用 | `src.postgresql.ha.run_ha_demo()` | `python -m src.postgresql.ha.replication` |
| MySQL | 基础 | `src.mysql.run_basic_demo()` | `python -m src.mysql.basic_usage` |
| MySQL | 特色 | `src.mysql.run_advanced_demo()` | `python -m src.mysql.advanced_usage` |
| MySQL | 高可用 | `src.mysql.ha.run_ha_demo()` | `python -m src.mysql.ha.replication` |
| RocketMQ | 基础 | `src.rocketmq.run_basic_demo()` | `python -m src.rocketmq.basic_usage` |
| RocketMQ | 特色 | `src.rocketmq.run_advanced_demo()` | `python -m src.rocketmq.advanced_usage` |
| RocketMQ | 高可用 | `src.rocketmq.ha.run_ha_demo()` | `python -m src.rocketmq.ha.cluster` |
| RabbitMQ | 基础 | `src.rabbitmq.run_basic_demo()` | `python -m src.rabbitmq.basic_usage` |
| RabbitMQ | 特色 | `src.rabbitmq.run_advanced_demo()` | `python -m src.rabbitmq.advanced_usage` |
| RabbitMQ | 高可用 | `src.rabbitmq.ha.run_ha_demo()` | `python -m src.rabbitmq.ha.cluster` |

### 1.2 预留 HTTP 路由约定（Phase 2 可选）

若引入 FastAPI 统一网关，建议路由格式：

- 格式：`/demo/{component}/{usage}`
- 示例：`/demo/redis/basic`、`/demo/elasticsearch/advanced`、`/demo/kafka/ha`
- 请求/响应：JSON；GET 用于无副作用演示，POST 用于有写操作演示；错误统一返回 `{"error": "...", "code": "..."}`。

---

## 2. 压测指标定义

| 指标 | 含义 | 测量方式 |
|------|------|----------|
| **QPS** | 每秒成功请求数 | 压测工具统计成功请求数 / 运行时间（秒） |
| **P50 延迟** | 50% 请求的响应时间（ms） | 收集每次请求耗时，取中位数 |
| **P99 延迟** | 99% 请求的响应时间（ms） | 同上，取 99 分位 |
| **故障恢复时间** | 从故障发生到服务恢复可用的时间（秒） | 故障注入后记录不可用开始/结束时间戳，仅高可用场景 |

### 2.1 压测场景约定

- **基础/特色用法**：单实例、无故障；重点报 QPS、P50、P99。
- **高可用**：多节点或故障注入；重点报故障恢复时间，以及恢复后的 QPS/P99 对比。

### 2.2 工具与脚本

- **推荐**：`pytest` + `pytest-benchmark`（项目已有）、`locust`/`wrk` 做 HTTP 压测（Phase 2）。
- **脚本位置**：`tests/test_performance.py`（Redis 已有）；新增脚本建议命名 `tests/test_perf_<component>.py`。
- **输出格式**：各入口函数返回 dict（含 `latency_ms`），可直接用于断言或汇总。

---

## 3. 可压测接口清单

| 组件 | 基础用法 | 特色用法 | 高可用 |
|------|----------|----------|--------|
| **Redis** | ✅ `run_basic_demo` via `main.py` | ✅ `run_all_scenarios()` | ✅ `run_sentinel_demo()` |
| **Elasticsearch** | ✅ `run_basic_demo()` | ✅ `run_advanced_demo()` | ✅ `run_ha_demo()` |
| **Kafka** | ✅ `run_basic_demo()` | ✅ `run_advanced_demo()` | ✅ `run_ha_demo()` |
| **MongoDB** | ✅ `run_basic_demo()` | ✅ `run_advanced_demo()` | ✅ `run_ha_demo()` |
| **PostgreSQL** | ✅ `run_basic_demo()` | ✅ `run_advanced_demo()` | ✅ `run_ha_demo()` |
| **MySQL** | ✅ `run_basic_demo()` | ✅ `run_advanced_demo()` | ✅ `run_ha_demo()` |
| **RocketMQ** | ✅ `run_basic_demo()` | ✅ `run_advanced_demo()` | ✅ `run_ha_demo()` |
| **RabbitMQ** | ✅ `run_basic_demo()` | ✅ `run_advanced_demo()` | ✅ `run_ha_demo()` |
| **Docker** | ✅ docker-compose 文件 | ✅ docker-compose-all | ✅ HA compose 文件 |
| **K8s** | ⬜ 待建 | ⬜ 待建 | ⬜ 待建 |

图例：✅ 已有可调用入口；⬜ 待建。

---

## 4. 入口函数返回结构约定

所有 `run_*_demo()` 函数返回统一结构：

```python
{
    "steps": ["✓ 步骤1说明", "✓ 步骤2说明", ...],  # 执行过程摘要
    "latency_ms": 123.45,                            # 总耗时（毫秒）
    "error": None,                                   # 无错误为 None，否则为错误信息字符串
    # 各函数可附加组件特有字段，如：
    # "cluster_health": {...}   # ES HA
    # "throughput": {...}       # Kafka HA
}
```

---

## 5. 故障注入场景速查

| 组件 | 故障注入命令 | 观察指标 | 恢复命令 |
|------|-------------|---------|---------|
| Redis 哨兵 | `docker stop lihong-redis-master` | 哨兵选主耗时（故障恢复时间） | `docker start lihong-redis-master` |
| ES 集群 | `docker stop lihong-es-node3` | 集群状态 yellow，分片 unassigned | `docker start lihong-es-node3` |
| Kafka 集群 | `docker stop lihong-kafka-2` | ISR 缩减，Consumer Rebalance 时间 | `docker start lihong-kafka-2` |
| MongoDB 副本集 | `docker stop lihong-mongo1` | 副本集选举新 Primary（10-30s） | `docker start lihong-mongo1` |
| PostgreSQL 主从 | `docker stop lihong-pg-primary` | 从库延迟变化，手动提升 | `docker start lihong-pg-primary` |
| MySQL 主从 | `docker stop lihong-mysql-master` | 从库 IO/SQL 线程停止 | `docker start lihong-mysql-master` |
| RocketMQ DLedger | `docker stop lihong-rocketmq-broker-0` | DLedger 选主（3-10s） | `docker start lihong-rocketmq-broker-0` |
| RabbitMQ 集群 | `docker stop lihong-rabbitmq-2` | Quorum Queue 仍服务（2/3 存活） | `docker start lihong-rabbitmq-2` |

---

## 6. 错误码与响应约定（HTTP 阶段启用时）

- `200`：成功，body 为演示结果或统计信息。
- `503`：依赖不可用（如 Redis/ES/Kafka 未启动），body `{"error": "service_unavailable", "message": "..."}`。
- `500`：演示执行异常，body `{"error": "internal", "message": "..."}`。

---

## 7. 更新说明

- 新增可压测入口时，请更新本文档「可压测接口清单」与 [00-tutorial-index.md](00-tutorial-index.md) 对应章节的「可压测接口」说明。
- 若新增指标或工具，请在本文档中补充并保持与 PRD「压测依据」一致。
