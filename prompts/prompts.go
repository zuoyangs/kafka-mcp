package prompts

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

// Register 注册所有 Kafka MCP Prompts
func Register(s *server.MCPServer) {
	s.AddPrompt(promptClusterInspection, handleClusterInspection)
	s.AddPrompt(promptConsumerLagDiagnosis, handleConsumerLagDiagnosis)
	s.AddPrompt(promptBrokerPerformance, handleBrokerPerformance)
	s.AddPrompt(promptTopicCapacityAnalysis, handleTopicCapacityAnalysis)
	s.AddPrompt(promptPartitionHealthCheck, handlePartitionHealthCheck)
	s.AddPrompt(promptBrokerJVMDiagnosis, handleBrokerJVMDiagnosis)
	s.AddPrompt(promptCrossIDCKafkaSync, handleCrossIDCKafkaSync)
	s.AddPrompt(promptTopicCleanupAnalysis, handleTopicCleanupAnalysis)
	s.AddPrompt(promptCostAnalysis, handleCostAnalysis)
	s.AddPrompt(promptCapacityPlanning, handleCapacityPlanning)
	s.AddPrompt(promptPerformanceDeepDive, handlePerformanceDeepDive)
	s.AddPrompt(promptKafkaPartitionCapacityMgmt, handleKafkaPartitionCapacityMgmt)
	s.AddPrompt(promptKafkaWritePerformance, handleKafkaWritePerformance)
	s.AddPrompt(promptKafkaConsumePerformance, handleKafkaConsumePerformance)
}

// ===== 1. 集群巡检 =====
var promptClusterInspection = mcp.NewPrompt("kafka_cluster_inspection",
	mcp.WithPromptDescription("Kafka 集群全面巡检：一键检查 Broker 状态、Controller、分区健康、消费积压、资源使用率、JVM/GC、网络流量，输出标准化巡检报告。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("kafka_cluster", mcp.ArgumentDescription("Kafka MCP 数据源名称（用于 Kafka API 查询，可选）")),
)

func handleClusterInspection(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]
	kc := req.Params.Arguments["kafka_cluster"]

	kcHint := ""
	if kc != "" {
		kcHint = fmt.Sprintf(`，Kafka API 工具使用 cluster="%s"`, kc)
	}

	instruction := fmt.Sprintf(`请对 Kafka 集群进行全面巡检。
- k8s 集群: %s | Strimzi 集群: %s | 命名空间: %s%s

## 巡检步骤

**第一步：KPI 总览**
调用 kafka_monitor_kpi_overview（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取 Controller、Broker 数、副本状态、流量、消息速率

**第二步：分区健康**
调用 kafka_monitor_topic_partitions（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 Under Min-ISR、离线分区、未完全复制分区

**第三步：消费积压**
调用 kafka_monitor_consumer_lag（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查各消费组积压量，积压持续增长需要关注

**第四步：Broker 资源**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 CPU/内存/磁盘使用率

**第五步：JVM/GC**
调用 kafka_monitor_broker_jvm（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 JVM 堆内存和 GC 状况

**第六步：网络**
调用 kafka_monitor_broker_network（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查网络线程和请求处理线程空闲率

## 输出格式
## Kafka 集群巡检报告 - %s
**巡检时间**: （当前时间）

### 集群状态
| 指标 | 值 | 状态 |
|------|-----|------|
| Controller | 1 | ✅/❌ |
| Broker 数 | x | ✅ |
| 离线分区 | 0 | ✅/❌ |
| Under Min-ISR | 0 | ✅/❌ |

### 资源使用率
（各 Broker 的 CPU/内存/磁盘）

### 消费积压 Top 10
（积压最大的消费组-Topic 组合）

### 异常项 / 风险项 / 优化建议`,
		c, sc, ns, kcHint,
		c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns, sc)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka 集群 %s 全面巡检", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 2. 消费积压诊断 =====
var promptConsumerLagDiagnosis = mcp.NewPrompt("kafka_consumer_lag_diagnosis",
	mcp.WithPromptDescription("Kafka 消费积压诊断：分析消费组积压原因，定位积压最严重的 Topic/Partition，评估消费者处理能力，给出扩容或优化建议。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("consumergroup", mcp.RequiredArgument(), mcp.ArgumentDescription("消费组名称")),
)

func handleConsumerLagDiagnosis(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]
	group := req.Params.Arguments["consumergroup"]

	instruction := fmt.Sprintf(`消费组 %s 出现积压，请诊断原因。

## 诊断步骤

**第一步：消费组详情**
调用 kafka_monitor_group_detail（cluster="%s", strimzi_cluster_name="%s", namespace="%s", consumergroup="%s"）
获取消费 QPS、积压量、按 Topic 维度的积压分布

**第二步：消费积压趋势**
调用 kafka_monitor_consumer_lag（cluster="%s", strimzi_cluster_name="%s", namespace="%s", consumergroup="%s"）
判断积压是持续增长还是稳定

**第三步：Topic 生产速率**
调用 kafka_monitor_topic_network（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
对比生产速率和消费速率，判断是生产突增还是消费变慢

**第四步：Broker 负载**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 Broker 是否过载导致消费变慢

## 输出要求
1. 积压量和趋势（增长/稳定/下降）
2. 按 Topic 维度的积压排行
3. 生产速率 vs 消费速率对比
4. 根因分析（消费者不足？Broker 过载？网络瓶颈？）
5. 建议（扩容消费者？优化消费逻辑？增加分区？）`,
		group, c, sc, ns, group, c, sc, ns, group, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("消费组 %s 积压诊断", group),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 3. Broker 性能排查 =====
var promptBrokerPerformance = mcp.NewPrompt("kafka_broker_performance",
	mcp.WithPromptDescription("Kafka Broker 性能问题排查：分析 Broker 的 CPU/内存/磁盘/网络/请求队列/线程池，定位性能瓶颈。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("symptom", mcp.RequiredArgument(), mcp.ArgumentDescription("症状描述，如：生产慢、消费慢、超时")),
)

func handleBrokerPerformance(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]
	symptom := req.Params.Arguments["symptom"]

	instruction := fmt.Sprintf(`Kafka 集群 %s 出现性能问题：%s。请排查。

## 排查步骤

**第一步：Broker 资源**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

**第二步：网络与请求**
调用 kafka_monitor_broker_network（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
重点关注 Network Processor 空闲率和 Request Handler 空闲率

**第三步：JVM/GC**
调用 kafka_monitor_broker_jvm（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

**第四步：分区与日志**
调用 kafka_monitor_broker_log（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 Leader 分区分布是否均衡

**第五步：副本复制**
调用 kafka_monitor_broker_replication（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 ISR 收缩情况

## 输出要求
1. 各 Broker 资源使用率对比
2. 网络线程/请求线程瓶颈分析
3. GC 影响评估
4. Leader 分区均衡性
5. 性能瓶颈定位和优化建议`,
		sc, symptom, c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 性能排查 - %s", sc, symptom),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 4. Topic 容量分析 =====
var promptTopicCapacityAnalysis = mcp.NewPrompt("kafka_topic_capacity_analysis",
	mcp.WithPromptDescription("Kafka Topic 容量分析：检查各 Topic 的存储大小、增长趋势、分区数合理性，给出容量规划建议。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("kafka_cluster", mcp.ArgumentDescription("Kafka MCP 数据源名称（可选）")),
)

func handleTopicCapacityAnalysis(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]
	kc := req.Params.Arguments["kafka_cluster"]

	apiStep := ""
	if kc != "" {
		apiStep = fmt.Sprintf(`
**额外步骤：Topic 详情**
调用 list_topic_details（cluster="%s"）获取各 Topic 的分区数、副本数、消息数、磁盘大小`, kc)
	}

	instruction := fmt.Sprintf(`请分析 Kafka 集群 %s 的 Topic 容量状况。

## 分析步骤

**第一步：Topic 存储**
调用 kafka_monitor_topic_logsize（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取各 Topic 的 Log Size 和增长趋势

**第二步：Topic 流量**
调用 kafka_monitor_topic_network（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取各 Topic 的入站/出站流量

**第三步：磁盘使用**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查各 Broker 磁盘使用率%s

## 输出要求
1. Top 10 大 Topic 排行（大小、增长速率）
2. 各 Broker 磁盘使用率
3. 按当前增长速率预估磁盘满的时间
4. 容量优化建议（调整 retention？增加磁盘？清理无用 Topic？）`,
		sc, c, sc, ns, c, sc, ns, c, sc, ns, apiStep)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s Topic 容量分析", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 5. 分区健康检查 =====
var promptPartitionHealthCheck = mcp.NewPrompt("kafka_partition_health_check",
	mcp.WithPromptDescription("Kafka 分区健康检查：检查 Under-Replicated、Under Min-ISR、离线分区、副本不足的 Topic，评估数据可靠性风险。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("kafka_cluster", mcp.ArgumentDescription("Kafka MCP 数据源名称（可选）")),
)

func handlePartitionHealthCheck(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]

	instruction := fmt.Sprintf(`请检查 Kafka 集群 %s 的分区健康状况。

## 检查步骤

**第一步：分区健康指标**
调用 kafka_monitor_topic_partitions（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 Under-Replicated、Under Min-ISR、离线分区、副本数不足

**第二步：副本复制状态**
调用 kafka_monitor_broker_replication（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 ISR 收缩/扩展速率、Leader Election 速率

**第三步：Broker 负载**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查是否有 Broker 过载导致副本同步落后

## 输出要求
1. 分区健康状态汇总表
2. Under-Replicated 的具体 Topic 列表
3. ISR 收缩原因分析
4. 数据可靠性风险评估
5. 修复建议`,
		sc, c, sc, ns, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 分区健康检查", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 6. Broker JVM 诊断 =====
var promptBrokerJVMDiagnosis = mcp.NewPrompt("kafka_broker_jvm_diagnosis",
	mcp.WithPromptDescription("Kafka Broker JVM 诊断：分析各 Broker 的 JVM 堆内存使用率、GC 频率和耗时，评估 GC 对 Broker 性能的影响。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
)

func handleBrokerJVMDiagnosis(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]

	instruction := fmt.Sprintf(`请诊断 Kafka 集群 %s 的 Broker JVM 状况。

## 诊断步骤

**第一步：JVM 内存与 GC**
调用 kafka_monitor_broker_jvm（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查各 Broker 的 JVM 堆使用率和 GC 频率/耗时

**第二步：Broker 资源**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 CPU 和内存使用情况

**第三步：副本复制影响**
调用 kafka_monitor_broker_replication（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
GC 暂停可能导致 ISR 收缩

## 输出要求
1. 各 Broker JVM 堆使用率排行
2. GC 频率和耗时分析（Young GC / Full GC）
3. GC 对 ISR 的影响评估
4. 优化建议（调整堆大小？调整 GC 参数？）`,
		sc, c, sc, ns, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s Broker JVM 诊断", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 7. 跨机房 Kafka 同步检查 =====
var promptCrossIDCKafkaSync = mcp.NewPrompt("kafka_cross_idc_sync_check",
	mcp.WithPromptDescription("跨机房 Kafka 数据同步检查：对比源 Kafka 和目标 Kafka 的 Topic Offset，确认跨机房同步是否正常、是否有延迟。"),
	mcp.WithArgument("topic",
		mcp.RequiredArgument(),
		mcp.ArgumentDescription("要检查的 Topic 名称"),
	),
	mcp.WithArgument("source_cluster",
		mcp.RequiredArgument(),
		mcp.ArgumentDescription("源 Kafka 集群名称，如 aliyun-kafka、tencent-ckafka"),
	),
	mcp.WithArgument("target_cluster",
		mcp.RequiredArgument(),
		mcp.ArgumentDescription("目标 Kafka 集群名称，如 rapid-elk-rke"),
	),
)

func handleCrossIDCKafkaSync(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	topic := req.Params.Arguments["topic"]
	source := req.Params.Arguments["source_cluster"]
	target := req.Params.Arguments["target_cluster"]

	instruction := fmt.Sprintf(`请检查 Topic "%s" 的跨机房 Kafka 同步状态。
源集群: %s → 目标集群: %s

## 检查步骤

**第一步：检查源 Kafka**
调用 get_topic_offsets（cluster="%s", topic="%s"）
获取源 Kafka 各分区的最新 Offset

**第二步：检查目标 Kafka**
调用 get_topic_offsets（cluster="%s", topic="%s"）
获取目标 Kafka 各分区的最新 Offset

**第三步：对比分析**
- 对比源和目标的 Offset 差值
- 如果目标 Offset 明显落后于源，说明同步有延迟
- 如果目标 Topic 不存在，说明同步链路可能断开

**第四步：检查同步 Pipeline**
建议用户通过 logstash-mcp 的 trace_flow 检查 kafka_sync Pipeline 状态

## 输出格式
| 分区 | 源 Offset | 目标 Offset | 差值 | 状态 |
|------|----------|-----------|------|------|
| 0 | 12345 | 12340 | 5 | ✅ |

## 命名规范
IDC 机房名称必须用英文：datacenter1/datacenter2
kafka_sync 描述为"跨机房 Kafka 同步"`, topic, source, target, source, topic, target, topic)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Topic %s 跨机房同步检查", topic),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 8. Topic 清理分析 =====
var promptTopicCleanupAnalysis = mcp.NewPrompt("kafka_topic_cleanup_analysis",
	mcp.WithPromptDescription("Kafka Topic 清理分析：找出无消费者的 Topic、长期无数据写入的 Topic、存储占用大但无活跃消费的 Topic，给出清理建议。"),
	mcp.WithArgument("kafka_cluster",
		mcp.RequiredArgument(),
		mcp.ArgumentDescription("Kafka MCP 数据源名称"),
	),
)

func handleTopicCleanupAnalysis(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	kc := req.Params.Arguments["kafka_cluster"]

	instruction := fmt.Sprintf(`请分析 Kafka 集群 %s 中可以清理的 Topic。

## 分析步骤

**第一步：获取 Topic 详情**
调用 list_topic_details（cluster="%s"）
获取所有 Topic 的分区数、副本数、消息数、磁盘大小

**第二步：获取消费组信息**
调用 list_consumer_groups（cluster="%s"）
获取所有消费组及其订阅的 Topic

**第三步：交叉分析**
找出以下类型的 Topic：
1. 无任何消费组订阅的 Topic（可能是废弃 Topic）
2. 消息数为 0 的 Topic（空 Topic）
3. 存储占用大但无活跃消费的 Topic

## 输出格式
### 建议清理的 Topic
| Topic | 大小 | 消息数 | 消费组数 | 清理原因 |
|-------|------|--------|---------|---------|
| xxx | 10GB | 0 | 0 | 空 Topic，无消费者 |

### 注意事项
- 标注哪些 Topic 可能是 kafka_sync 的中间 Topic，不能随意删除
- 标注风险等级（低/中/高）

## 命名规范
IDC 机房名称必须用英文：datacenter1/datacenter2`, kc, kc, kc)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s Topic 清理分析", kc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 9. 成本分析 =====
var promptCostAnalysis = mcp.NewPrompt("kafka_cost_analysis",
	mcp.WithPromptDescription("Kafka 集群成本分析：核算集群资源配置与实际使用率，按 Topic 维度分析流量占比，评估资源利用率和优化空间，给出降本建议。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("kafka_cluster", mcp.ArgumentDescription("Kafka MCP 数据源名称（可选，用于获取 Topic 详情）")),
)

func handleCostAnalysis(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]
	kc := req.Params.Arguments["kafka_cluster"]

	apiStep := ""
	if kc != "" {
		apiStep = fmt.Sprintf(`
**第四步：Topic 详情**
调用 list_topic_details（cluster="%s"）
获取各 Topic 的分区数、副本数、消息数、磁盘大小`, kc)
	}

	instruction := fmt.Sprintf(`请对 Kafka 集群 %s 进行成本分析。

## 分析步骤

**第一步：资源配置与实际使用**
调用 kafka_monitor_cost_overview（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取：
- 配置资源：CPU/内存/存储 × 副本数 = 总配置量
- 实际使用：CPU/内存/磁盘实际使用量
- 计算利用率 = 实际使用 / 配置总量

**第二步：Topic 流量分布**
调用 kafka_monitor_topic_traffic_topn（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取 Top 20 流量 Topic，计算各 Topic 的流量占比

**第三步：Broker 负载均衡**
调用 kafka_monitor_broker_balance（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查各 Broker 的负载是否均衡%s

## 输出格式

### 资源配置与利用率
| 资源 | 单 Broker 配置 | Broker 数 | 总配置 | 实际使用 | 利用率 |
|------|-------------|----------|--------|---------|--------|
| CPU | x 核 | n | xn 核 | y 核 | y/xn%% |
| 内存 | x GB | n | xn GB | y GB | y/xn%% |
| 磁盘 | x GB | n | xn GB | y GB | y/xn%% |

### ZK 资源（同上格式）

### Topic 流量 Top 10（占比）
| Topic | 入站流量 | 占比 | 存储大小 | 占比 |

### 成本优化建议
1. 资源利用率低的维度 → 缩容建议
2. 流量集中的 Topic → 是否可以优化 retention
3. Broker 负载不均 → 分区重分配建议
4. 无流量的 Topic → 清理建议`, sc, c, sc, ns, c, sc, ns, c, sc, ns, apiStep)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 成本分析", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 10. 容量规划 =====
var promptCapacityPlanning = mcp.NewPrompt("kafka_capacity_planning",
	mcp.WithPromptDescription("Kafka 集群容量规划：基于当前磁盘使用率、数据增长趋势、Topic 存储分布，预测磁盘满的时间，给出扩容方案（加磁盘/加 Broker/调整 retention）。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
)

func handleCapacityPlanning(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]

	instruction := fmt.Sprintf(`请对 Kafka 集群 %s 进行容量规划分析。

## 分析步骤

**第一步：当前容量水位**
调用 kafka_monitor_capacity_watermark（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取：
- 各 Broker 磁盘使用率/使用量/剩余量
- 数据磁盘比（Log Size / 磁盘总量）
- 1 小时和 24 小时的 Log 增长量

**第二步：Topic 存储排行**
调用 kafka_monitor_topic_traffic_topn（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取存储占用最大的 Topic 和增长最快的 Topic

**第三步：Broker 资源使用**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取 CPU/内存使用率，评估是否有其他资源瓶颈

## 输出格式

### 当前容量状态
| Broker | 磁盘总量 | 已用 | 剩余 | 使用率 | 状态 |
|--------|---------|------|------|--------|------|
| kafka-0 | 500GB | 400GB | 100GB | 80%% | ⚠️ |

### 增长趋势
- 过去 1 小时增长: x GB
- 过去 24 小时增长: y GB
- 日均增长: z GB
- 按当前速率，预计 N 天后磁盘使用率达到 90%%

### 存储占用 Top 10 Topic
| Topic | 当前大小 | 1h 增量 | 占总存储比 |

### 扩容方案对比
| 方案 | 操作 | 预计效果 | 风险 | 成本 |
|------|------|---------|------|------|
| A: 调整 retention | 缩短 retention.ms | 释放 x GB | 低 | 0 |
| B: 清理无用 Topic | 删除废弃 Topic | 释放 y GB | 低 | 0 |
| C: 扩容磁盘 | PVC 扩容到 x GB | 延长 N 天 | 中 | $$ |
| D: 加 Broker | 新增 1 个 Broker | 分摊负载 | 高 | $$$ |`, sc, c, sc, ns, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 容量规划", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 11. 性能深度分析 =====
var promptPerformanceDeepDive = mcp.NewPrompt("kafka_performance_deep_dive",
	mcp.WithPromptDescription("Kafka 性能深度分析：从请求延迟、线程池饱和度、Broker 负载均衡、消费者吞吐、磁盘 I/O 等多维度全面评估集群性能，定位瓶颈并给出调优建议。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
)

func handlePerformanceDeepDive(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]

	instruction := fmt.Sprintf(`请对 Kafka 集群 %s 进行性能深度分析。

## 分析步骤（共 6 步）

**第一步：请求性能**
调用 kafka_monitor_request_performance（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
分析：
- Produce/Fetch 请求 QPS 和失败率
- Request/Response Queue Size（队列堆积）
- Log Flush 延迟
- Network Processor 空闲率（<30%% = 网络线程过载）
- Request Handler 空闲率（<30%% = 请求处理过载）

**第二步：Broker 负载均衡**
调用 kafka_monitor_broker_balance（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
分析各 Broker 的 Leader 分区数、流量、CPU、磁盘是否均衡

**第三步：消费者吞吐**
调用 kafka_monitor_consumer_throughput（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
对比生产速率和消费速率，找出消费能力不足的消费组

**第四步：JVM/GC 影响**
调用 kafka_monitor_broker_jvm（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
评估 GC 对请求延迟的影响

**第五步：副本复制健康**
调用 kafka_monitor_broker_replication（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 ISR 收缩频率（影响数据可靠性和延迟）

**第六步：资源瓶颈**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 CPU/内存/磁盘是否是瓶颈

## 输出格式

### 性能评分卡
| 维度 | 指标 | 当前值 | 阈值 | 评分 |
|------|------|--------|------|------|
| 请求处理 | Network Processor 空闲率 | xx%% | >30%% | ✅/⚠️/❌ |
| 请求处理 | Request Handler 空闲率 | xx%% | >30%% | ✅/⚠️/❌ |
| 请求处理 | 失败请求率 | xx/s | 0 | ✅/❌ |
| 负载均衡 | Leader 分区标准差 | xx | <10 | ✅/⚠️ |
| 消费能力 | 积压增长的消费组数 | x | 0 | ✅/⚠️ |
| JVM | GC 暂停时间 | xx ms | <500ms | ✅/⚠️ |
| 副本同步 | ISR 收缩速率 | xx/s | 0 | ✅/❌ |
| 资源 | CPU 使用率 | xx%% | <80%% | ✅/⚠️ |
| 资源 | 磁盘使用率 | xx%% | <85%% | ✅/⚠️ |

### 瓶颈定位
（明确指出当前最大的性能瓶颈是什么）

### 调优建议
（按优先级排列，标注风险等级和预期效果）`, sc,
		c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 性能深度分析", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 12. Kafka 分区容量管理 =====
var promptKafkaPartitionCapacityMgmt = mcp.NewPrompt("kafka_partition_capacity_management",
	mcp.WithPromptDescription("Kafka 分区容量管理分析：围绕 Broker 数量、分区数量、副本因子的联动关系，评估分区规格是否合理，给出容量计算公式、扩容路径、风险阈值和汇报话术。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("kafka_cluster", mcp.ArgumentDescription("Kafka MCP 数据源名称（可选）")),
)

func handleKafkaPartitionCapacityMgmt(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]
	kc := req.Params.Arguments["kafka_cluster"]

	apiStep := ""
	if kc != "" {
		apiStep = fmt.Sprintf(`
**第四步：Topic 详情**
调用 list_topic_details（cluster="%s"）获取各 Topic 的分区数、副本数、消息数、磁盘大小
调用 cluster_overview（cluster="%s"）获取集群总分区数`, kc, kc)
	}

	instruction := fmt.Sprintf(`请对 Kafka 集群 %s 进行分区容量管理分析。

## 核心方法论

### 分区数量黄金法则
- 单 Topic 分区数 = max(生产者吞吐 / 单分区写入上限, 消费者实例数)
- 单分区写入上限: 约 10MB/s（取决于消息大小和磁盘性能）
- 单 Broker 建议分区数: ≤ 4000（含副本）
- 集群总分区数: ≤ Broker 数 × 4000

### 副本因子
- 生产环境: replication.factor = 3（容忍 2 个 Broker 故障）
- 日志场景: replication.factor = 2（可接受少量丢失）
- min.insync.replicas = replication.factor - 1

### 容量计算公式

  单 Topic 日存储 = 日消息量 x 平均消息大小 x replication.factor
  集群日存储 = 各 Topic 日存储之和
  所需磁盘 = 集群日存储 x retention.days x 1.1(预留10%%%%)
  所需 Broker 数 = max(总分区数/4000, 总磁盘/单Broker磁盘, 总流量/单Broker网络上限)

## 数据采集步骤

**第一步：集群资源配置**
调用 kafka_monitor_cost_overview（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

**第二步：Broker 负载均衡**
调用 kafka_monitor_broker_balance（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取各 Broker 的 Leader 分区数、总分区数、流量

**第三步：容量水位**
调用 kafka_monitor_capacity_watermark（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）%s

## 输出格式

### 1. 集群分区概览
| 指标 | 当前值 | 建议范围 | 状态 |
|------|--------|---------|------|
| Broker 数 | N | - | - |
| 总分区数（含副本） | X | ≤ N×4000 | ✅/⚠️ |
| 每 Broker 平均分区数 | X/N | ≤ 4000 | ✅/⚠️ |
| 副本数 <3 的 Topic 数 | Y | 0 | ✅/❌ |

### 2. 分区规格异常 Topic
| Topic | 分区数 | 副本数 | 大小 | 流量 | 问题 | 建议 |

### 3. 扩容决策矩阵
| 场景 | 触发条件 | 操作路径 | 风险 |
|------|---------|---------|------|
| 磁盘 >80%% | 容量不足 | 1.调整retention 2.扩磁盘 3.加Broker | 低→高 |
| 单Broker分区 >4000 | 管理开销大 | 加 Broker + 分区重分配 | 中 |
| 消费积压持续增长 | 消费能力不足 | 增加分区数 + 消费者实例 | 低 |
| Leader 分布不均 | 流量热点 | preferred leader election | 低 |

### 4. 汇报话术模板
> Kafka 集群 %s 共 N 个 Broker，承载 X 个分区（含副本）。
> 每 Broker 平均 Y 个分区，[在/超出]建议范围（≤4000）。
> 磁盘使用率 P%%，按日增 D GB 计算，预计 T 天后需要扩容。
> 建议：[具体操作]。`, sc, c, sc, ns, c, sc, ns, c, sc, ns, apiStep, sc)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 分区容量管理", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 13. Kafka 写入/生产性能分析 =====
var promptKafkaWritePerformance = mcp.NewPrompt("kafka_write_performance_analysis",
	mcp.WithPromptDescription("Kafka 写入/生产性能专项分析：从 Produce QPS、失败率、Request Queue、Network Processor 空闲率、磁盘 I/O、副本同步等维度分析生产端瓶颈。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
)

func handleKafkaWritePerformance(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]

	instruction := fmt.Sprintf(`请对 Kafka 集群 %s 进行写入/生产性能专项分析。

## 关键指标与阈值
| 指标 | 健康 | 警告 | 严重 |
|------|------|------|------|
| Produce 失败率 | 0 | >0 | 持续>0 |
| Request Queue Size | <100 | 100-1000 | >1000 |
| Network Processor 空闲率 | >50%% | 30-50%% | <30%% |
| Request Handler 空闲率 | >50%% | 30-50%% | <30%% |
| Log Flush P50 延迟 | <10ms | 10-100ms | >100ms |
| ISR 收缩速率 | 0 | >0 | 持续>0 |

## 数据采集步骤

**第一步：请求性能**
调用 kafka_monitor_request_performance（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

**第二步：Broker 网络**
调用 kafka_monitor_broker_network（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

**第三步：副本复制**
调用 kafka_monitor_broker_replication（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

**第四步：Broker 资源**
调用 kafka_monitor_broker_resources（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

**第五步：JVM/GC**
调用 kafka_monitor_broker_jvm（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）

## 输出格式

### 写入性能评分卡
| 维度 | 指标 | 当前值 | 阈值 | 评分 |

### 瓶颈定位（按优先级）
1. Produce 失败 > 0 → 检查 acks 配置和 Broker 可用性
2. Request Queue 堆积 → Broker 处理能力不足
3. Network Processor 空闲率 <30%% → 网络线程过载，加 num.network.threads
4. Request Handler 空闲率 <30%% → 请求处理过载，加 num.io.threads
5. Log Flush 延迟高 → 磁盘 I/O 瓶颈
6. ISR 收缩 → 副本同步落后，检查网络和磁盘

### 调优建议
| 参数 | 当前值 | 建议值 | 效果 | 风险 |`, sc,
		c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 写入性能分析", sc),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}

// ===== 14. Kafka 消费性能分析 =====
var promptKafkaConsumePerformance = mcp.NewPrompt("kafka_consume_performance_analysis",
	mcp.WithPromptDescription("Kafka 消费性能专项分析：从消费 QPS、积压趋势、生产/消费速率对比、Fetch 请求率、消费组状态等维度分析消费端瓶颈，给出扩容和优化建议。"),
	mcp.WithArgument("cluster", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 集群名称")),
	mcp.WithArgument("strimzi_cluster_name", mcp.RequiredArgument(), mcp.ArgumentDescription("Strimzi Kafka 集群名称")),
	mcp.WithArgument("namespace", mcp.RequiredArgument(), mcp.ArgumentDescription("k8s 命名空间")),
	mcp.WithArgument("consumergroup", mcp.ArgumentDescription("消费组名称（可选，不填则分析所有消费组）")),
)

func handleKafkaConsumePerformance(_ context.Context, req mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
	c := req.Params.Arguments["cluster"]
	sc := req.Params.Arguments["strimzi_cluster_name"]
	ns := req.Params.Arguments["namespace"]
	group := req.Params.Arguments["consumergroup"]

	groupHint := "所有消费组"
	if group != "" {
		groupHint = "消费组 " + group
	}

	instruction := fmt.Sprintf(`请对 Kafka 集群 %s 的消费性能进行专项分析，范围：%s。

## 关键指标与阈值
| 指标 | 健康 | 警告 | 严重 |
|------|------|------|------|
| 消费积压 | 稳定或下降 | 缓慢增长 | 持续快速增长 |
| 消费/生产速率比 | ≥1.0 | 0.8-1.0 | <0.8 |
| Fetch 失败率 | 0 | >0 | 持续>0 |

## 数据采集步骤

**第一步：消费者吞吐评估**
调用 kafka_monitor_consumer_throughput（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
对比各消费组的消费 QPS 和对应 Topic 的生产速率

**第二步：消费积压详情**
调用 kafka_monitor_consumer_lag（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
获取各消费组-Topic 维度的积压量

**第三步：请求性能**
调用 kafka_monitor_request_performance（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查 Fetch 请求失败率

**第四步：Broker 负载**
调用 kafka_monitor_broker_balance（cluster="%s", strimzi_cluster_name="%s", namespace="%s"）
检查是否有 Broker 过载导致消费变慢

## 输出格式

### 消费能力评估
| 消费组 | 消费 QPS | 生产 QPS | 速率比 | 积压量 | 趋势 | 状态 |
|--------|---------|---------|--------|--------|------|------|

### 积压 Top 10（消费组-Topic）
| 消费组 | Topic | 积压量 | 消费 QPS | 生产 QPS | 缺口 |

### 扩容建议
| 消费组 | 当前消费者数 | 当前分区数 | 建议消费者数 | 建议分区数 | 理由 |

### 优化建议
1. 消费者数 < 分区数 → 增加消费者实例
2. 消费者数 = 分区数但仍积压 → 优化消费逻辑或增加分区
3. 单分区积压 → 检查是否有数据倾斜
4. 所有分区均匀积压 → 消费者处理能力不足`, sc, groupHint,
		c, sc, ns, c, sc, ns, c, sc, ns, c, sc, ns)

	return mcp.NewGetPromptResult(
		fmt.Sprintf("Kafka %s 消费性能分析 - %s", sc, groupHint),
		[]mcp.PromptMessage{{Role: mcp.RoleUser, Content: mcp.NewTextContent(instruction)}},
	), nil
}
