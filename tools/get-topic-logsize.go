package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerTopicLogSize(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_topic_logsize",
mcp.WithDescription(`【Topic 存储与增长趋势诊断】磁盘容量、数据膨胀、异常 Topic：
1. Topic 日志大小（磁盘占用）
2. 1小时增量、24小时增量
3. Offset 增长速率
用于定位：磁盘快速占满、日志暴增、无效数据堆积、容量规划`),			clusterParam(), strimziParam(), nsParam(), topicParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			topic := getTopicFilter(req)
			return helper.multiQueryResult(ctx, "Kafka Topic 存储", map[string]string{
				"log_size_by_topic":     fmt.Sprintf(`sum(kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s"}) by (topic)`, c, ns, sc, topic),
				"log_increase_by_topic": fmt.Sprintf(`sum(delta(kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s"}[1h])) by (topic)`, c, ns, sc, topic),
				"offset_rate_by_topic":  fmt.Sprintf(`sum(rate(kafka_log_log_logendoffset{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic=~"%s"}[5m])) by (topic)`, c, ns, sc, topic),
			})
		},
	)
}