# Kafka MCP Server

基于 Go 实现的 Kafka MCP Server，支持多集群管理，兼容 Kafka 2.2 / 2.4 / 2.7，提供三种安全认证方式。

## 多集群架构

在 etc/config.yaml 中集中定义所有集群连接信息，每个 tool 调用时通过可选的 cluster 参数指定目标集群，不传则使用默认集群。

yaml配置示例：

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

## 认证方式

| 类型 | auth_type | 说明 |
|------|-----------|------|
| 无认证 | none | 直连，无需凭证 |
| API Key | apikey | SASL/PLAIN，需 api_key + api_secret |
| Bearer Token | bearer | SASL/OAUTHBEARER，需 bearer_token |

## MCP Tools

| Tool | 说明 |
|------|------|
| list_clusters | 列出所有已配置的集群 |
| list_topics | 列出所有 Topic |
| describe_topic | 查看 Topic 详细配置 |
| create_topic | 创建 Topic |
| delete_topic | 删除 Topic |
| get_topic_offsets | 获取各分区最新 offset |
| list_brokers | 列出集群 Broker |
| list_consumer_groups | 列出消费者组 |
| describe_consumer_group | 查看消费者组详情 |
| delete_consumer_group | 删除消费者组 |
| produce_message | 发送消息 |
| consume_messages | 消费消息 |

除 list_clusters 外，所有 tool 都支持可选的 cluster 参数。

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

{
  "mcpServers": {
    "kafka": {
      "command": "/path/to/kafka-mcp-server",
      "args": ["-config", "/path/to/etc/config.yaml"]
    }
  }
}
