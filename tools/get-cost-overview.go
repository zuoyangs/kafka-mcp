package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerCostOverview(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_cost_overview",
mcp.WithDescription(`【集群资源成本概览】资源配额、实际使用率、ROI 分析：
1. Kafka Broker 申请的 CPU/内存/磁盘/副本数
2. ZK 节点资源配置
3. 实际使用 CPU/内存/磁盘
用于资源成本核算、容量规划、浪费定位、资源扩容依据`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka 集群成本概览", map[string]string{
				"kafka_cpu_per_broker":    fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_resources_limits_cpu_in_mcores{cluster="%s",kf_cluster="%s",cluster_namespace="%s"}) / 1000`, c, sc, ns),
				"kafka_memory_per_broker":  fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_resources_limits_memory_in_bytes{cluster="%s",kf_cluster="%s",cluster_namespace="%s"})`, c, sc, ns),
				"kafka_storage_per_broker": fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_storage_size{cluster="%s",kf_cluster="%s",cluster_namespace="%s"})`, c, sc, ns),
				"kafka_replicas":          fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_replicas{cluster="%s",kf_cluster="%s",cluster_namespace="%s"})`, c, sc, ns),
				"zk_cpu_per_node":         fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_zookeeper_resources_limits_cpu_in_mcores{cluster="%s",kf_cluster="%s",cluster_namespace="%s"}) / 1000`, c, sc, ns),
				"zk_memory_per_node":      fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_zookeeper_resources_limits_memory_in_bytes{cluster="%s",kf_cluster="%s",cluster_namespace="%s"})`, c, sc, ns),
				"zk_storage_per_node":     fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_zookeeper_storage_size{cluster="%s",kf_cluster="%s",cluster_namespace="%s"})`, c, sc, ns),
				"zk_replicas":             fmt.Sprintf(`sum by (cluster, kf_cluster) (sre_metrics_enhancer_midware_kafka_zookeeper_replicas{cluster="%s",kf_cluster="%s",cluster_namespace="%s"})`, c, sc, ns),
				"kafka_cpu_actual":        fmt.Sprintf(`sum(rate(process_cpu_seconds_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}[5m])) * 100`, c, ns, sc),
				"kafka_memory_actual":     fmt.Sprintf(`sum(container_memory_working_set_bytes{cluster="%s",namespace="%s",pod=~"%s-kafka-.*",container="kafka"})`, c, ns, sc),
				"kafka_disk_actual":       fmt.Sprintf(`sum(kubelet_volume_stats_used_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"})`, c, ns, sc),
			})
		},
	)
}