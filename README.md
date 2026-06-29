# Kafka MCP Server

基于 Go 实现的 Kafka MCP Server，支持多集群管理，兼容 Kafka 2.2 / 2.4 / 2.7，提供三种安全认证方式。

## 多集群架构

在 etc/config.yaml 中集中定义所有集群连接信息，每个 tool 调用时通过可选的 cluster 参数指定目标集群，不传则使用默认集群。

yaml配置示例：

```yaml
default_cluster: production

clusters:
  production:
    brokers: [prod-broker1:9092, prod-broker2:9092]
    kafka_version: "2.7"
    auth_type: apikey
    api_key: "prod-key"
    api_secret: "prod-secret"
    tls_enabled: true

  staging:
    brokers: [staging-broker1:9092]
    kafka_version: "2.4"
    auth_type: bearer
    bearer_token: "staging-oauth-token"

  development:
    brokers: [localhost:9092]
    kafka_version: "2.2"
    auth_type: none
```

## 认证方式

| 类型 | auth_type | 说明 |
|------|-----------|------|
| 无认证 | none | 直连，无需凭证 |
| API Key | apikey | SASL/PLAIN，需 api_key + api_secret |
| Bearer Token | bearer | SASL/OAUTHBEARER，需 bearer_token |

## MCP Tools

### 集群管理

| Tool | 说明 |
|------|------|
| list_clusters | 列出所有已配置的 Kafka 集群及连接信息 |
| cluster_overview | 获取集群概览：Kafka 版本、Broker 数量及 IP、Topic 数量、总分区数 |

### Topic 管理

| Tool | 说明 |
|------|------|
| list_topics | 列出所有 Topic，支持关键词过滤，返回分区数和副本数 |
| describe_topic | 查看指定 Topic 的详细配置信息 |
| list_topic_details | 列出所有 Topic 详情统计：分区数、副本因子、ISR 数量、消息数、磁盘占用，按大小降序排列 |
| get_topic_offsets | 获取 Topic 各分区的最新 offset |

### Broker 管理

| Tool | 说明 |
|------|------|
| list_brokers | 列出集群中所有 Broker |

### Consumer Group 管理

| Tool | 说明 |
|------|------|
| list_consumer_groups | 列出所有消费者组，包含状态和成员数 |
| describe_consumer_group | 查看消费者组详细信息 |

### 消息消费

| Tool | 说明 |
|------|------|
| consume_messages | 从指定 Topic 分区消费消息，支持指定 offset 和数量限制 |

### 监控指标（Thanos/Prometheus）

| Tool | 说明 |
|------|------|
| kpi_overview | KPI 总览：集群消费延迟、Producer 写入速率、Consumer 消费速率、Topic 流量 TopN、Broker 资源使用率 |
| topic_partitions | Topic 分区状态：Leader 分布、ISR 情况、离线分区数 |
| consumer_lag | Consumer Group 消费延迟：各分区 lag 值、积压时间、积压消息数 |
| topic_network | Topic 网络流量：Produce/Total Fetch 字节速率 |
| topic_logsize | Topic 消息积压：各分区消息总数、末次消息时间戳 |
| topic_topn | Topic 流量 TopN：Produce/Fetch 字节速率排行榜 |
| broker_resources | Broker 资源使用率：CPU、内存、磁盘、网络 IO |
| broker_balance | Broker 负载均衡状态：Leader 分区分布、流量分布 |
| broker_network | Broker 网络流量：入站/出站字节速率、请求数 |
| broker_jvm | Broker JVM 状态：GC 次数/时长、堆内存使用、活跃线程数 |
| broker_replication | Broker 副本同步状态：Follower fetch 延迟、LEO/LAG |
| broker_log | Broker 日志统计：日志级别分布、各类错误计数 |
| consumer_throughput | Consumer 吞吐量：消费消息数/秒、消费字节/秒 |
| request_performance | 请求性能：Produce/Fetch 请求的 P99/最大延迟 |
| zookeeper | Zookeeper 状态：连接数、Watch 数、延迟统计 |
| capacity_watermark | 容量水位：磁盘使用率、各挂载点容量 |
| cost_overview | 成本概览：流量计费、存储计费、冷热分层统计 |
| group_detail | Consumer Group 详情：成员列表、分区分配、各分区 lag |

除 list_clusters 外，所有 tool 都支持可选的 cluster 参数，指定目标集群。

## 构建与运行

1. 复制示例配置文件：

```bash
cp etc/config.yaml.example etc/config.yaml
```

2. 编辑 `etc/config.yaml`，填入真实值：

```yaml
default_cluster: production

clusters:
  production:
    brokers: [prod-broker1:9092, prod-broker2:9092]
    kafka_version: "2.7"
    auth_type: apikey
    api_key: "prod-key"
    api_secret: "prod-secret"
    tls_enabled: true

  staging:
    brokers: [staging-broker1:9092]
    kafka_version: "2.4"
    auth_type: bearer
    bearer_token: "staging-oauth-token"

  development:
    brokers: [localhost:9092]
    kafka_version: "2.2"
    auth_type: none
```

3. 构建和运行：

```bash
# 构建
go build -o kafka-mcp-server .

# 使用 etc/config.yaml 启动（默认 stdio 模式）
./kafka-mcp-server -config etc/config.yaml

# 使用 etc/config.yaml 启动（HTTP 模式）
./kafka-mcp-server -config etc/config.yaml -transport http -addr :8082

# 指定其他配置文件
./kafka-mcp-server -config /path/to/cfg.yaml
```

不提供配置文件时，回退到环境变量（单集群模式）。

## MCP 集成

```json
{
  "mcpServers": {
    "kafka": {
      "command": "/path/to/kafka-mcp-server",
      "args": ["-config", "/path/to/etc/config.yaml"]
    }
  }
}
```
