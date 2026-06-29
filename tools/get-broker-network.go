package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerBrokerNetwork(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_broker_network",
mcp.WithDescription(`【Broker 网络与请求队列诊断】请求堵塞、流量过载定位：
1. 入站/出站流量带宽水位
2. 生产/消费请求 QPS
3. Request Queue 堆积 → 请求排队超时
4. Network Processor 空闲率 <30% → 网络线程饱和
5. Request Handler 空闲率 <30% → 业务线程饱和
用于定位：请求超时、生产卡顿、消费延迟、连接被拒绝`),			clusterParam(), strimziParam(), nsParam(), topicParam(), brokerParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			topic := getTopicFilter(req)
			broker := getBrokerFilter(req, sc)
			return helper.multiQueryResult(ctx, "Kafka Broker 网络", map[string]string{
				"bytes_in_by_broker":   fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!="",kubernetes_pod_name=~"%s"}[90s])) by (kubernetes_pod_name)`, c, ns, sc, topic, broker),
				"bytes_out_by_broker":  fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesout_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!="",kubernetes_pod_name=~"%s"}[90s])) by (kubernetes_pod_name)`, c, ns, sc, topic, broker),
				"produce_request_rate": fmt.Sprintf(`sum(irate(kafka_network_requestmetrics_requests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",request="Produce"}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"fetch_request_rate":   fmt.Sprintf(`sum(irate(kafka_network_requestmetrics_requests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",request="FetchConsumer"}[5m])) by (kubernetes_pod_name)`, c, ns, sc),
				"request_queue_size":   fmt.Sprintf(`kafka_network_requestchannel_requestqueuesize{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"network_idle_pct":     fmt.Sprintf(`kafka_network_socketserver_networkprocessoravgidlepercent{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"request_handler_idle": fmt.Sprintf(`kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_count{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
			})
		},
	)
}