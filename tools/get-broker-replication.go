package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerBrokerReplication(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_broker_replication",
mcp.WithDescription(`【副本复制链路诊断】Follower 同步能力、数据可靠性核心：
1. 副本复制入/出流量
2. ISR 频繁收缩/扩张 → Follower 跟不上 Leader
3. Leader 选举频繁 → 集群不稳定
4. LogCleaner 执行状态
用于诊断：数据同步延迟、ISR 抖动、Unclean Leader 风险、数据丢失隐患`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka Broker 副本复制", map[string]string{
				"replication_bytes_in":  fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_replicationbytesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"replication_bytes_out": fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_replicationbytesout_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"isr_shrink_rate":       fmt.Sprintf(`sum(irate(kafka_server_replicamanager_isrshrinks_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"isr_expand_rate":       fmt.Sprintf(`sum(irate(kafka_server_replicamanager_isrexpands_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"leader_election_rate":  fmt.Sprintf(`sum(irate(kafka_controller_controllerstats_leaderelectionrateandtimems_count{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[5m]))`, c, ns, sc),
				"log_cleaner_time":      fmt.Sprintf(`kafka_log_logcleaner_cleaner_recopy_percent{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
			})
		},
	)
}