# 教程总目录

按 PRD「组件 × 用法」矩阵组织。每格对应：教程小节、代码入口、可压测接口（见 [01-api-and-load-test-spec.md](01-api-and-load-test-spec.md)）。

图例：✅ 已实现可压测接口；⬜ 待建。

---

## 存储

| 组件 | 基础用法 | 特色用法 | 高可用 |
|------|----------|----------|--------|
| **Redis** | ✅ [1.1](#11-redis-基础用法) | ✅ [1.2](#12-redis-特色用法) | ✅ [1.3](#13-redis-高可用) |
| **Elasticsearch** | ✅ [2.1](#21-elasticsearch-基础用法) | ✅ [2.2](#22-elasticsearch-特色用法) | ✅ [2.3](#23-elasticsearch-高可用) |
| **MongoDB** | ✅ [3.1](#31-mongodb-基础用法) | ✅ [3.2](#32-mongodb-特色用法) | ✅ [3.3](#33-mongodb-高可用) |
| **PostgreSQL** | ✅ [4.1](#41-postgresql-基础用法) | ✅ [4.2](#42-postgresql-特色用法) | ✅ [4.3](#43-postgresql-高可用) |
| **MySQL** | ✅ [5.1](#51-mysql-基础用法) | ✅ [5.2](#52-mysql-特色用法) | ✅ [5.3](#53-mysql-高可用) |

---

### 1.1 Redis 基础用法

- **内容**：String/Hash/List/Set/ZSet/GEO/Stream/HyperLogLog/Bitmap 操作，连接与配置，压缩存储。
- **代码入口**：`main.py` → `data_structures()`、`cache_strategies()`、`rate_limiting()`、`leaderboard()`、`transactions()`、`pubsub()`
- **模块**：`src/redis/data_structures.py`、`src/redis/cache_strategies.py`、`src/redis/rate_limiter.py`、`src/redis/leaderboard.py`、`src/redis/transaction_manager.py`、`src/redis/pubsub_manager.py`
- **可压测接口**：`python main.py`（运行全部 demo）；各函数可独立调用，如 `python -c "from main import data_structures; data_structures()"`

### 1.2 Redis 特色用法

- **内容**：滑动窗口/令牌桶/漏桶限流、排行榜（赛季榜）、Stream 五大生产场景（订单/日志/数据同步/通知/事件溯源）、Lua 脚本原子操作、简单搜索索引。
- **代码入口**：`src/redis/stream_usage.py` → `run_all_scenarios()`；`src/redis/lua_scripts.py`；`src/redis/search_index.py`
- **可压测接口**：`python -m src.redis.stream_usage`；`python -c "from src.redis import run_all_scenarios; run_all_scenarios()"`

### 1.3 Redis 高可用

- **内容**：哨兵模式（1主+2从+3哨兵）；自动故障切换演示；故障恢复时间测量。
- **代码入口**：`src/redis/ha/sentinel.py` → `run_sentinel_demo()` / `main()`
- **Docker 环境**：`docker/redis/docker-compose-ha.yml`（1主+2从+3哨兵）
- **可压测接口**：`python -m src.redis.ha.sentinel`；`python -c "from src.redis.ha import run_sentinel_demo; print(run_sentinel_demo())"`
- **故障注入**：`docker stop lihong-redis-master`，观察哨兵选主；`docker start lihong-redis-master` 恢复。

---

### 2.1 Elasticsearch 基础用法

- **内容**：索引管理（创建/删除/mapping/settings）、文档 CRUD、批量写入（bulk）、match/term/range/multi_match 搜索、词条聚合/平均值聚合/时间维度聚合。
- **代码入口**：`src/elasticsearch/basic_usage.py` → `run_basic_demo()`
- **Docker 环境**：`docker/elasticsearch/docker-compose.yml`（单节点 + Kibana）
- **可压测接口**：`python -m src.elasticsearch.basic_usage`；`python -c "from src.elasticsearch import run_basic_demo; print(run_basic_demo())"`

### 2.2 Elasticsearch 特色用法

- **内容**：自定义分析器、Bool 复合查询（must/should/filter）、搜索结果高亮、Function Score 打分调优、Search After 深翻页、管道聚合（Pipeline Aggregation）。
- **代码入口**：`src/elasticsearch/advanced_usage.py` → `run_advanced_demo()`
- **可压测接口**：`python -m src.elasticsearch.advanced_usage`；`python -c "from src.elasticsearch import run_advanced_demo; print(run_advanced_demo())"`

### 2.3 Elasticsearch 高可用

- **内容**：三节点集群健康状态、节点与分片分布、写读延迟探针、副本分配验证；故障注入方法（停节点观察 yellow/red 变化）。
- **代码入口**：`src/elasticsearch/ha/cluster.py` → `run_ha_demo()`
- **Docker 环境**：`docker/elasticsearch/docker-compose-cluster.yml`（3节点集群 + Kibana）
- **可压测接口**：`python -m src.elasticsearch.ha.cluster`；`python -c "from src.elasticsearch.ha import run_ha_demo; print(run_ha_demo())"`
- **故障注入**：`docker stop lihong-es-node3`，观察集群变为 yellow；`docker start lihong-es-node3` 恢复。

---

### 3.1 MongoDB 基础用法

- **内容**：集合 CRUD（插入/查询/更新/删除）、投影/排序/分页、批量操作、索引创建（单字段/复合/全文）。
- **代码入口**：`src/mongodb/basic_usage.py` → `run_basic_demo()`
- **Docker 环境**：`docker/mongodb/docker-compose.yml`（单节点）
- **可压测接口**：`python -m src.mongodb.basic_usage`；`python -c "from src.mongodb import run_basic_demo; print(run_basic_demo())"`

### 3.2 MongoDB 特色用法

- **内容**：聚合管道（$match/$group/$sort/$project）、$lookup 关联查询、数组操作（$push/$pull/$addToSet）、TTL 索引、嵌套文档查询。
- **代码入口**：`src/mongodb/advanced_usage.py` → `run_advanced_demo()`
- **可压测接口**：`python -m src.mongodb.advanced_usage`；`python -c "from src.mongodb import run_advanced_demo; print(run_advanced_demo())"`

### 3.3 MongoDB 高可用

- **内容**：副本集状态（rs.status()）、写关注（Write Concern）验证、读偏好（Read Preference）、写读延迟探针。
- **代码入口**：`src/mongodb/ha/replica_set.py` → `run_ha_demo()`
- **Docker 环境**：`docker/mongodb/docker-compose-rs.yml`（3节点副本集）
- **可压测接口**：`python -m src.mongodb.ha.replica_set`；`python -c "from src.mongodb.ha import run_ha_demo; print(run_ha_demo())"`
- **故障注入**：`docker stop lihong-mongo1`，观察副本集选举新 Primary。

---

### 4.1 PostgreSQL 基础用法

- **内容**：DDL（建表/索引）、CRUD、参数化查询、事务控制（转账示例）、分页查询（LIMIT/OFFSET）。
- **代码入口**：`src/postgresql/basic_usage.py` → `run_basic_demo()`
- **Docker 环境**：`docker/postgresql/docker-compose.yml`（单节点）
- **可压测接口**：`python -m src.postgresql.basic_usage`；`python -c "from src.postgresql import run_basic_demo; print(run_basic_demo())"`

### 4.2 PostgreSQL 特色用法

- **内容**：JSONB 列存储与 GIN 索引查询（@>）、窗口函数（ROW_NUMBER/RANK/LAG）、递归 CTE（组织层级）、COPY 批量导入（≈千行/ms）、全文搜索（tsvector/tsquery）。
- **代码入口**：`src/postgresql/advanced_usage.py` → `run_advanced_demo()`
- **可压测接口**：`python -m src.postgresql.advanced_usage`；`python -c "from src.postgresql import run_advanced_demo; print(run_advanced_demo())"`

### 4.3 PostgreSQL 高可用

- **内容**：pg_stat_replication（主库从库延迟）、连接统计、写读延迟探针。
- **代码入口**：`src/postgresql/ha/replication.py` → `run_ha_demo()`
- **Docker 环境**：`docker/postgresql/docker-compose-replication.yml`（主从流复制）
- **可压测接口**：`python -m src.postgresql.ha.replication`；`python -c "from src.postgresql.ha import run_ha_demo; print(run_ha_demo())"`
- **故障注入**：`docker stop lihong-pg-primary`，手动提升从库。

---

### 5.1 MySQL 基础用法

- **内容**：DDL、CRUD（参数化查询）、批量插入（executemany）、事务与回滚、分页查询（LIMIT/OFFSET）。
- **代码入口**：`src/mysql/basic_usage.py` → `run_basic_demo()`
- **Docker 环境**：`docker/mysql/docker-compose.yml`（单节点）
- **可压测接口**：`python -m src.mysql.basic_usage`；`python -c "from src.mysql import run_basic_demo; print(run_basic_demo())"`

### 5.2 MySQL 特色用法

- **内容**：JSON 列存储与查询（->>/CAST）、全文索引（MATCH...AGAINST）、ON DUPLICATE KEY UPDATE（upsert）、窗口函数（MySQL 8.0+）、EXPLAIN 查询计划分析。
- **代码入口**：`src/mysql/advanced_usage.py` → `run_advanced_demo()`
- **可压测接口**：`python -m src.mysql.advanced_usage`；`python -c "from src.mysql import run_advanced_demo; print(run_advanced_demo())"`

### 5.3 MySQL 高可用

- **内容**：SHOW MASTER STATUS（Binlog 位点）、SHOW REPLICA STATUS（从库延迟）、连接数统计、写读延迟探针。
- **代码入口**：`src/mysql/ha/replication.py` → `run_ha_demo()`
- **Docker 环境**：`docker/mysql/docker-compose-replication.yml`（GTID 主从复制）
- **可压测接口**：`python -m src.mysql.ha.replication`；`python -c "from src.mysql.ha import run_ha_demo; print(run_ha_demo())"`
- **故障注入**：`docker stop lihong-mysql-master`，手动提升从库。

---

## 消息

| 组件 | 基础用法 | 特色用法 | 高可用 |
|------|----------|----------|--------|
| **Kafka** | ✅ [6.1](#61-kafka-基础用法) | ✅ [6.2](#62-kafka-特色用法) | ✅ [6.3](#63-kafka-高可用) |
| **RocketMQ** | ✅ [7.1](#71-rocketmq-基础用法) | ✅ [7.2](#72-rocketmq-特色用法) | ✅ [7.3](#73-rocketmq-高可用) |
| **RabbitMQ** | ✅ [8.1](#81-rabbitmq-基础用法) | ✅ [8.2](#82-rabbitmq-特色用法) | ✅ [8.3](#83-rabbitmq-高可用) |

---

### 6.1 Kafka 基础用法

- **内容**：Topic 管理（创建/分区）、生产者同步/异步发送、消费者拉取与手动提交偏移量、分区信息查询。
- **代码入口**：`src/kafka/basic_usage.py` → `run_basic_demo()`
- **Docker 环境**：`docker/kafka/docker-compose.yml`（单节点 + Kafka UI）
- **可压测接口**：`python -m src.kafka.basic_usage`；`python -c "from src.kafka import run_basic_demo; print(run_basic_demo())"`

### 6.2 Kafka 特色用法

- **内容**：幂等生产者（Exactly-Once）、死信队列（DLQ）、应用层消息路由（按 event_type）、窗口聚合、Consumer Lag 监控。
- **代码入口**：`src/kafka/advanced_usage.py` → `run_advanced_demo()`
- **可压测接口**：`python -m src.kafka.advanced_usage`；`python -c "from src.kafka import run_advanced_demo; print(run_advanced_demo())"`

### 6.3 Kafka 高可用

- **内容**：三 Broker 集群元数据、多生产者并发吞吐量测试（QPS）、多消费者组并行消费、副本与 ISR 状态说明；故障注入方法。
- **代码入口**：`src/kafka/ha/cluster.py` → `run_ha_demo()`
- **Docker 环境**：`docker/kafka/docker-compose-cluster.yml`（3 Broker + Kafka UI）
- **可压测接口**：`python -m src.kafka.ha.cluster`；`python -c "from src.kafka.ha import run_ha_demo; print(run_ha_demo())"`
- **故障注入**：`docker stop lihong-kafka-2`，观察 ISR 缩减与消费者 Rebalance；`docker start lihong-kafka-2` 恢复。

---

### 7.1 RocketMQ 基础用法

- **内容**：Producer 同步/异步/单向发送、Tag 过滤订阅、Push Consumer 消费、消息属性、持久化。
- **代码入口**：`src/rocketmq/basic_usage.py` → `run_basic_demo()`
- **Docker 环境**：`docker/rocketmq/docker-compose.yml`（NameServer + Broker + Proxy + Dashboard）
- **依赖**：`pip install rocketmq>=0.3.0`（需 C 扩展，或使用 gRPC 5.x 版本）
- **可压测接口**：`python -m src.rocketmq.basic_usage`；`python -c "from src.rocketmq import run_basic_demo; print(run_basic_demo())"`

### 7.2 RocketMQ 特色用法

- **内容**：延迟消息（18 个延迟级别）、顺序消息（ShardingKey 同 Queue FIFO）、事务消息（2PC）、SQL92 属性过滤、批量发送、DLQ 死信处理。
- **代码入口**：`src/rocketmq/advanced_usage.py` → `run_advanced_demo()`
- **可压测接口**：`python -m src.rocketmq.advanced_usage`；`python -c "from src.rocketmq import run_advanced_demo; print(run_advanced_demo())"`

### 7.3 RocketMQ 高可用

- **内容**：DLedger Raft 主从自动切换架构说明、多 Broker 吞吐量测试、NameServer 集群特性。
- **代码入口**：`src/rocketmq/ha/cluster.py` → `run_ha_demo()`
- **Docker 环境**：`docker/rocketmq/docker-compose-cluster.yml`（2 NameServer + 3 Broker DLedger）
- **可压测接口**：`python -m src.rocketmq.ha.cluster`；`python -c "from src.rocketmq.ha import run_ha_demo; print(run_ha_demo())"`
- **故障注入**：`docker stop lihong-rocketmq-broker-0`，DLedger 自动选新主（通常 3-10 秒）。

---

### 8.1 RabbitMQ 基础用法

- **内容**：Direct Exchange（点对点）、Fanout Exchange（广播）、Topic Exchange（通配符 `*`/`#` 路由）、消息 ack/nack、持久化（durable queue + persistent message）。
- **代码入口**：`src/rabbitmq/basic_usage.py` → `run_basic_demo()`
- **Docker 环境**：`docker/rabbitmq/docker-compose.yml`（单节点 + Management UI）
- **可压测接口**：`python -m src.rabbitmq.basic_usage`；`python -c "from src.rabbitmq import run_basic_demo; print(run_basic_demo())"`

### 8.2 RabbitMQ 特色用法

- **内容**：死信队列（DLX + TTL 超时转移）、优先级队列（x-max-priority）、RPC 请求/应答模式（Correlation ID + Reply Queue）、消费者限流（basic_qos）。
- **代码入口**：`src/rabbitmq/advanced_usage.py` → `run_advanced_demo()`
- **可压测接口**：`python -m src.rabbitmq.advanced_usage`；`python -c "from src.rabbitmq import run_advanced_demo; print(run_advanced_demo())"`

### 8.3 RabbitMQ 高可用

- **内容**：Quorum Queue（Raft 一致性，替代旧 Mirrored Queue）、集群节点信息（Management API）、写读延迟探针。
- **代码入口**：`src/rabbitmq/ha/cluster.py` → `run_ha_demo()`
- **Docker 环境**：`docker/rabbitmq/docker-compose-cluster.yml`（3节点集群）
- **可压测接口**：`python -m src.rabbitmq.ha.cluster`；`python -c "from src.rabbitmq.ha import run_ha_demo; print(run_ha_demo())"`
- **故障注入**：`docker stop lihong-rabbitmq-2`，Quorum Queue 仍可服务（majority=2/3 存活）。

---

## 运行时 / 部署

| 组件 | 基础用法 | 特色用法 | 高可用 |
|------|----------|----------|--------|
| **Docker** | ✅ [9.1](#91-docker-基础用法) | ✅ [9.2](#92-docker-特色用法) | ✅ [9.3](#93-docker-高可用) |
| **K8s** | ⬜ [10.1](#10x-k8s) | ⬜ [10.2](#10x-k8s) | ⬜ [10.3](#10x-k8s) |

---

### 9.1 Docker 基础用法

- **内容**：单组件容器化运行（Redis/ES/Kafka 各自独立 docker-compose）。
- **文件**：
  - `docker/redis/docker-compose.yml` — Redis 单机
  - `docker/elasticsearch/docker-compose.yml` — ES 单节点 + Kibana
  - `docker/kafka/docker-compose.yml` — Kafka 单节点 + Kafka UI
- **启动**：
  ```bash
  # Redis
  docker compose -f docker/redis/docker-compose.yml up -d
  # Elasticsearch
  docker compose -f docker/elasticsearch/docker-compose.yml up -d
  # Kafka
  docker compose -f docker/kafka/docker-compose.yml up -d
  ```

### 9.2 Docker 特色用法

- **内容**：一键启动所有组件，统一开发环境。
- **文件**：`docker/docker-compose-all.yml`
- **启动**：`docker compose -f docker/docker-compose-all.yml up -d`
- **端口速查**：Redis `:6379`、Elasticsearch `:9200`、Kibana `:5601`、Kafka `:9092`、Kafka UI `:8080`
- **资源要求**：推荐 8GB+ RAM。

### 9.3 Docker 高可用

- **内容**：多节点高可用拓扑，包含故障注入方法与恢复步骤。
- **文件**：
  - `docker/redis/docker-compose-ha.yml` — Redis 1主+2从+3哨兵
  - `docker/elasticsearch/docker-compose-cluster.yml` — ES 3节点集群
  - `docker/kafka/docker-compose-cluster.yml` — Kafka 3 Broker 集群
- **压测验证**：
  - Redis：`python -c "from src.redis.ha import run_sentinel_demo; print(run_sentinel_demo())"` 然后 `docker stop lihong-redis-master` 测故障恢复时间。
  - ES：`python -c "from src.elasticsearch.ha import run_ha_demo; print(run_ha_demo())"` 然后停节点观察集群状态。
  - Kafka：`python -c "from src.kafka.ha import run_ha_demo; print(run_ha_demo())"` 然后停 Broker 观察 ISR 变化。

---

### 10.x K8s

- Phase 3 待建（HPA、多副本、ConfigMap 配置注入等）。

---

## 快速开始

```bash
# 1. 克隆并安装依赖
pip install -r requirements.txt

# 2. 一键启动所有依赖（需 Docker）
docker compose -f docker/docker-compose-all.yml up -d

# 3. 运行 Redis 全部演示（无需 Docker，仅需本地 Redis）
python main.py

# 4. 运行 ES 基础演示（需 ES 已启动）
python -c "from src.elasticsearch import run_basic_demo; r=run_basic_demo(); [print(s) for s in r['steps']]"

# 5. 运行 Kafka 基础演示（需 Kafka 已启动）
python -c "from src.kafka import run_basic_demo; r=run_basic_demo(); [print(s) for s in r['steps']]"
```

---

## 环境要求

| 组件 | 版本要求 | Docker 镜像 |
|------|----------|-------------|
| Python | 3.12+ | — |
| Redis | 6.0+ | redis:7.2-alpine |
| Elasticsearch | 8.x | docker.elastic.co/elasticsearch/elasticsearch:8.12.0 |
| Kafka | 3.x | confluentinc/cp-kafka:7.6.0 |
| MongoDB | 7.0+ | mongo:7.0 |
| PostgreSQL | 16+ | postgres:16-alpine |
| MySQL | 8.0+ | mysql:8.0 |
| RocketMQ | 5.x | apache/rocketmq:5.2.0 |
| RabbitMQ | 3.13+ | rabbitmq:3.13-management-alpine |
| Docker | 24+ | — |

---

## 更新说明

- 新增或修改组件/用法时，请同步更新本目录矩阵表（✅/⬜ 状态）及 [01-api-and-load-test-spec.md](01-api-and-load-test-spec.md) 中的可压测入口列表。
- 模块路径规范：`src/<组件>/<basic_usage|advanced_usage|ha>/*.py`，入口函数统一命名为 `run_basic_demo()` / `run_advanced_demo()` / `run_ha_demo()`。
