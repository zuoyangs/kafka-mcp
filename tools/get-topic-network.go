package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerTopicNetwork(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_topic_network",
mcp.WithDescription(`【Topic 级流量分析】定位大流量、热点 Topic、流量倾斜：
1. 各 Topic 入网/出网流量
2. 消息生产速率
3. 生产/消费请求 QPS
用于定位：热点 Topic、流量突增、不合理大 Topic、业务流量分布异常`),			clusterParam(), strimziParam(), nsParam(), topicParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			topic := getTopicFilter(req)
			return helper.multiQueryResult(ctx, "Kafka Topic 网络流量", map[string]string{
				"bytes_in_by_topic":    fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!=""}[90s])) by (topic)`, c, ns, sc, topic),
				"bytes_out_by_topic":   fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_bytesout_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!=""}[90s])) by (topic)`, c, ns, sc, topic),
				"messages_in_by_topic": fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_messagesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!=""}[90s])) by (topic)`, c, ns, sc, topic),
				"produce_req_by_topic": fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_totalproducerequests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!=""}[90s])) by (topic)`, c, ns, sc, topic),
				"fetch_req_by_topic":   fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_totalfetchrequests_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s",topic!=""}[90s])) by (topic)`, c, ns, sc, topic),
			})
		},
	)
}