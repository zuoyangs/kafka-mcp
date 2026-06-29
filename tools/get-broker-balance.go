package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerBrokerBalance(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_broker_balance",
mcp.WithDescription(`【Broker 负载均衡诊断】集群负载是否均匀、是否存在热点 Broker：
1. Leader 分区分布
2. 总分区分布
3. 流量分布（入/出）
4. CPU 使用率分布
5. 磁盘使用率分布
用于定位：负载倾斜、热点 Broker、分区重分配必要性`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka Broker 负载均衡", map[string]string{
				"leader_count_by_broker":     fmt.Sprintf(`kafka_server_replicamanager_leadercount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"partition_count_by_broker":  fmt.Sprintf(`kafka_server_replicamanager_partitioncount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"bytes_in_by_broker":         fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!=""}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"bytes_out_by_broker":        fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesout_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!=""}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"cpu_by_broker":              fmt.Sprintf(`sum(rate(process_cpu_seconds_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}[5m])) by (kubernetes_pod_name) * 100`, c, ns, sc),
				"disk_usage_by_broker":       fmt.Sprintf(`(kubelet_volume_stats_used_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}) / (kubelet_volume_stats_capacity_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"})`, c, ns, sc, c, ns, sc),
			})
		},
	)
}