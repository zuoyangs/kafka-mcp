package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerTopicTrafficTopN(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_topic_traffic_topn",
mcp.WithDescription(`【Topic 流量 TopN 排行榜】定位真正消耗资源的热点：
1. 入网流量 TOP20
2. 出站流量 TOP20
3. 消息速率 TOP20
4. 存储占用 TOP20
5. 增长速度 TOP20
用于成本分摊、热点治理、大 Topic 优化、流量管控`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka Topic 流量排行", map[string]string{
				"bytes_in_topn":    fmt.Sprintf(`topk(20, sum by (topic) (irate(kafka_server_brokertopicmetrics_bytesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!=""}[5m])))`, c, ns, sc),
				"bytes_out_topn":   fmt.Sprintf(`topk(20, sum by (topic) (irate(kafka_server_brokertopicmetrics_bytesout_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!=""}[5m])))`, c, ns, sc),
				"messages_in_topn": fmt.Sprintf(`topk(20, sum by (topic) (irate(kafka_server_brokertopicmetrics_messagesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!=""}[5m])))`, c, ns, sc),
				"log_size_topn":    fmt.Sprintf(`topk(20, sum by (topic) (kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}))`, c, ns, sc),
				"log_increase_topn": fmt.Sprintf(`topk(20, sum by (topic) (increase(kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[1h])))`, c, ns, sc),
			})
		},
	)
}