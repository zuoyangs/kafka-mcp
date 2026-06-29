package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerTopicPartitions(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_topic_partitions",
			mcp.WithDescription(`【Topic 分区可靠性诊断】数据安全核心指标：
1. 未完全复制的分区（Under Replicated）→ 副本同步失败
2. At Min ISR / Under Min ISR 分区 → 数据丢失高风险
3. 离线分区数量 → 集群不可用指标
4. 副本数 < 3 的 Topic → 高可用风险
5. 分区可靠性异常直接影响数据不丢失、不重复、不乱序
用于故障：数据丢失风险、分区不可用、ISR 异常`),
			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka Topic 分区健康", map[string]string{
				"under_replicated":       fmt.Sprintf(`sum(kafka_cluster_partition_underreplicated{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"at_min_isr":             fmt.Sprintf(`sum(kafka_cluster_partition_atminisr{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"under_min_isr":          fmt.Sprintf(`sum(kafka_cluster_partition_underminisr{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"offline_partitions":     fmt.Sprintf(`sum(kafka_controller_kafkacontroller_offlinepartitionscount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"replica_lt3":            fmt.Sprintf(`count(kafka_topic_partitions{cluster="%s",namespace="%s",strimzi_io_cluster="%s"} < 3)`, c, ns, sc),
				"under_replicated_trend": fmt.Sprintf(`sum(kafka_cluster_partition_underreplicated{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}) by (topic)`, c, ns, sc),
			})
		},
	)
}