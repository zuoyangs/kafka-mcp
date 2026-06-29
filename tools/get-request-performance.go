package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerRequestPerformance(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_request_performance",
mcp.WithDescription(`【生产/消费请求性能全景诊断】定位请求慢、失败、堵塞：
1. Produce/Fetch 请求 QPS
2. 失败请求率（生产/消费）
3. 请求队列、响应队列长度
4. Log Flush 延迟（P50）
5. 网络/业务线程空闲率
用于定位：生产失败、消费超时、请求堆积、线程饱和`),			clusterParam(), strimziParam(), nsParam(), brokerParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			broker := getBrokerFilter(req, sc)
			return helper.multiQueryResult(ctx, "Kafka 请求性能", map[string]string{
				"produce_request_rate":       fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_totalproducerequests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!="",kubernetes_pod_name=~"%s"}[90s])) by (kubernetes_pod_name)`, c, ns, sc, broker),
				"failed_produce_rate":        fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_failedproducerequests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!="",kubernetes_pod_name=~"%s"}[90s])) by (kubernetes_pod_name)`, c, ns, sc, broker),
				"fetch_request_rate":         fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_totalfetchrequests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!="",kubernetes_pod_name=~"%s"}[90s])) by (kubernetes_pod_name)`, c, ns, sc, broker),
				"failed_fetch_rate":          fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_failedfetchrequests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!="",kubernetes_pod_name=~"%s"}[90s])) by (kubernetes_pod_name)`, c, ns, sc, broker),
				"request_queue_size":         fmt.Sprintf(`kafka_network_requestchannel_requestqueuesize{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"response_queue_size":        fmt.Sprintf(`kafka_network_requestchannel_responsequeuesize{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"log_flush_latency_p50":      fmt.Sprintf(`kafka_log_logflushstats_logflushrateandtimems{cluster="%s",namespace="%s",strimzi_io_cluster="%s",quantile="0.50"}`, c, ns, sc),
				"network_processor_idle_pct": fmt.Sprintf(`kafka_network_socketserver_networkprocessoravgidle_percent{cluster="%s",namespace="%s",strimzi_io_cluster="%s"} * 100`, c, ns, sc),
				"request_handler_idle_pct":   fmt.Sprintf(`kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_count{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
			})
		},
	)
}