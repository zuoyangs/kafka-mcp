package tools

import (
	"context"
	"fmt"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerKPIOverview(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_kpi_overview",
			mcp.WithDescription(`【Kafka 集群核心 KPI 总览】集群健康度一站式诊断：
1. 集群是否有 Controller（必须=1）
2. 在线 Broker 数量是否正常
3. Unclean Leader 选举是否发生（数据丢失风险）
4. 在线副本总数是否符合预期
5. 集群整体入网/出网流量、消息生产速率、生产请求QPS
用于快速判断集群是否处于健康运行状态，是故障排查的第一入口`),
			clusterParam(), strimziParam(), nsParam(), topicParam(), brokerParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			topic := getTopicFilter(req)
			broker := getBrokerFilter(req, sc)
			return helper.multiQueryResult(ctx, "Kafka KPI 总览", map[string]string{
				"active_controller":     fmt.Sprintf(`kafka_controller_kafkacontroller_activecontrollercount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"} == 1`, c, ns, sc),
				"brokers_online":        fmt.Sprintf(`count(kafka_server_replicamanager_leadercount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"unclean_leader_election": fmt.Sprintf(`sum(irate(kafka_controller_controllerstats_uncleanleaderelections_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[5m]))`, c, ns, sc),
				"online_replicas":       fmt.Sprintf(`sum(kafka_server_replicamanager_partitioncount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"bytes_out_rate":        fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesout_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!="",kubernetes_pod_name=~"%s"}[1m]))`, c, ns, sc, topic, broker),
				"bytes_in_rate":         fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!="",kubernetes_pod_name=~"%s"}[90s]))`, c, ns, sc, topic, broker),
				"messages_in_rate":      fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_messagesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!="",kubernetes_pod_name=~"%s"}[1m]))`, c, ns, sc, topic, broker),
				"produce_request_rate":  fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_totalproducerequests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!="",kubernetes_pod_name=~"%s"}[1m]))`, c, ns, sc, topic, broker),
			})
		},
	)
}