# 多组件实战教程与可运行示例库

**Python 实战**：Redis、Elasticsearch、Kafka、MongoDB、PostgreSQL、MySQL、RabbitMQ、RocketMQ 的基础用法、特色用法与高可用演示，每格均有可压测接口与 Docker 编排。

## 快速开始

```bash
# 1. 克隆仓库，创建虚拟环境
python -m venv venv && source venv/bin/activate  # Windows: venv\Scripts\activate

# 2. 安装依赖
pip install -r requirements.txt

# 3. 启动所需服务（以 Redis 为例）
docker compose -f docker/redis/docker-compose.yml up -d

# 4. 运行演示（默认 Redis 全部演示）
python main.py

# 5. 查看所有可用组件和命令
python main.py --list
```

## 统一演示入口

`main.py` 是所有组件的统一入口，通过 `--component` 和 `--mode` 参数选择要运行的组件与演示类型：

```bash
python main.py                                    # Redis 全部演示（默认）
python main.py --component elasticsearch          # Elasticsearch 全部演示
python main.py --component kafka --mode basic     # Kafka 基础用法
python main.py --component mongodb --mode advanced
python main.py --component postgresql --mode ha
python main.py --list                             # 列出所有组件和模式
```

**可用模式：**

| 模式 | 说明 |
|------|------|
| `basic` | 基础用法演示 |
| `advanced` | 特色/进阶用法演示 |
| `ha` | 高可用演示（需 HA 编排启动） |
| `all` | 依次运行 basic + advanced + ha（默认） |

## 组件覆盖矩阵

| 组件 | 基础用法 | 特色用法 | 高可用 | Docker 单机 | Docker HA |
|------|:-------:|:-------:|:------:|:-----------:|:---------:|
| **Redis** | ✅ | ✅ | ✅ | ✅ | ✅ 哨兵(1主2从3哨兵) |
| **Elasticsearch** | ✅ | ✅ | ✅ | ✅ | ✅ 3节点集群 |
| **Kafka** | ✅ | ✅ | ✅ | ✅ | ✅ 3 Broker集群 |
| **MongoDB** | ✅ | ✅ | ✅ | ✅ | ✅ 副本集 |
| **PostgreSQL** | ✅ | ✅ | ✅ | ✅ | ✅ 主从复制 |
| **MySQL** | ✅ | ✅ | ✅ | ✅ | ✅ 主从复制 |
| **RabbitMQ** | ✅ | ✅ | ✅ | ✅ | ✅ 集群 |
| **RocketMQ** | ✅ | ✅ | ✅ | ✅ | ✅ 集群 |
| **K8s** | ⬜ | ⬜ | ⬜ | — | — |

详细目录 → [docs/00-tutorial-index.md](docs/00-tutorial-index.md)  
接口规范 → [docs/01-api-and-load-test-spec.md](docs/01-api-and-load-test-spec.md)

## 启动各组件服务

### 单独启动

```bash
# Redis（单机）
docker compose -f docker/redis/docker-compose.yml up -d
# Redis（哨兵 HA：1主+2从+3哨兵）
docker compose -f docker/redis/docker-compose-ha.yml up -d

# Elasticsearch（单节点+Kibana :5601）
docker compose -f docker/elasticsearch/docker-compose.yml up -d
# Elasticsearch（3节点集群）
docker compose -f docker/elasticsearch/docker-compose-cluster.yml up -d

# Kafka（单节点+Kafka UI :8080）
docker compose -f docker/kafka/docker-compose.yml up -d
# Kafka（3 Broker集群）
docker compose -f docker/kafka/docker-compose-cluster.yml up -d

# MongoDB（单机）
docker compose -f docker/mongodb/docker-compose.yml up -d
# MongoDB（副本集）
docker compose -f docker/mongodb/docker-compose-rs.yml up -d

# PostgreSQL（单机）
docker compose -f docker/postgresql/docker-compose.yml up -d
# PostgreSQL（主从复制）
docker compose -f docker/postgresql/docker-compose-replication.yml up -d

# MySQL（单机）
docker compose -f docker/mysql/docker-compose.yml up -d
# MySQL（主从复制）
docker compose -f docker/mysql/docker-compose-replication.yml up -d

# RabbitMQ（单机）
docker compose -f docker/rabbitmq/docker-compose.yml up -d
# RabbitMQ（集群）
docker compose -f docker/rabbitmq/docker-compose-cluster.yml up -d

# RocketMQ（单机）
docker compose -f docker/rocketmq/docker-compose.yml up -d
# RocketMQ（集群）
docker compose -f docker/rocketmq/docker-compose-cluster.yml up -d
```

### 一键启动所有组件（需要 8GB+ RAM）

```bash
docker compose -f docker/docker-compose-all.yml up -d
```

**常用端口：**

| 服务 | 端口 |
|------|------|
| Redis | `:6379` |
| Elasticsearch | `:9200` |
| Kibana | `:5601` |
| Kafka | `:9092` |
| Kafka UI | `:8080` |
| MongoDB | `:27017` |
| PostgreSQL | `:5432` |
| MySQL | `:3306` |
| RabbitMQ | `:5672` / 管理界面 `:15672` |
| RocketMQ Broker | `:10911` |

## 项目结构

```
.
├── main.py                          # 统一演示入口（支持所有组件）
├── requirements.txt
├── config/
│   ├── redis_config.yaml
│   ├── elasticsearch_config.yaml
│   ├── kafka_config.yaml
│   ├── mongodb_config.yaml
│   ├── postgresql_config.yaml
│   ├── mysql_config.yaml
│   ├── rabbitmq_config.yaml
│   └── rocketmq_config.yaml
├── src/
│   ├── redis/
│   │   ├── client.py
│   │   ├── data_structures.py
│   │   ├── cache_strategies.py
│   │   ├── rate_limiter.py
│   │   ├── leaderboard.py
│   │   ├── transaction_manager.py
│   │   ├── pubsub_manager.py
│   │   ├── stream_usage.py
│   │   ├── lua_scripts.py
│   │   ├── search_index.py
│   │   └── ha/sentinel.py
│   ├── elasticsearch/
│   │   ├── client.py
│   │   ├── basic_usage.py
│   │   ├── advanced_usage.py
│   │   └── ha/cluster.py
│   ├── kafka/
│   │   ├── client.py
│   │   ├── basic_usage.py
│   │   ├── advanced_usage.py
│   │   └── ha/cluster.py
│   ├── mongodb/
│   │   ├── client.py
│   │   ├── basic_usage.py
│   │   ├── advanced_usage.py
│   │   └── ha/replica_set.py
│   ├── postgresql/
│   │   ├── client.py
│   │   ├── basic_usage.py
│   │   ├── advanced_usage.py
│   │   └── ha/replication.py
│   ├── mysql/
│   │   ├── client.py
│   │   ├── basic_usage.py
│   │   ├── advanced_usage.py
│   │   └── ha/replication.py
│   ├── rabbitmq/
│   │   ├── client.py
│   │   ├── basic_usage.py
│   │   ├── advanced_usage.py
│   │   └── ha/cluster.py
│   └── rocketmq/
│       ├── client.py
│       ├── basic_usage.py
│       ├── advanced_usage.py
│       └── ha/cluster.py
├── docker/
│   ├── docker-compose-all.yml       # 一键启动全部
│   ├── redis/
│   │   ├── docker-compose.yml
│   │   └── docker-compose-ha.yml
│   ├── elasticsearch/
│   │   ├── docker-compose.yml
│   │   └── docker-compose-cluster.yml
│   ├── kafka/
│   │   ├── docker-compose.yml
│   │   └── docker-compose-cluster.yml
│   ├── mongodb/
│   │   ├── docker-compose.yml
│   │   └── docker-compose-rs.yml
│   ├── postgresql/
│   │   ├── docker-compose.yml
│   │   └── docker-compose-replication.yml
│   ├── mysql/
│   │   ├── docker-compose.yml
│   │   └── docker-compose-replication.yml
│   ├── rabbitmq/
│   │   ├── docker-compose.yml
│   │   └── docker-compose-cluster.yml
│   └── rocketmq/
│       ├── docker-compose.yml
│       └── docker-compose-cluster.yml
├── docs/
│   ├── 00-tutorial-index.md         # 教程总目录
│   └── 01-api-and-load-test-spec.md # 接口规范与压测指标
└── tests/
    └── test_performance.py          # 性能测试
```
