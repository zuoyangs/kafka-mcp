package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerGroupDetail(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_group_detail",
mcp.WithDescription(`【消费组深度诊断】单个消费组全维度健康检查：
1. 消费 QPS、总 Lag
2. 按 Topic 维度的消费速度与堆积
3. 分区级消费进度
用于定位：消费阻塞、消费停滞、重试风暴、死循环、消费能力不足`),			clusterParam(), strimziParam(), nsParam(), topicParam(),
			mcp.WithString("consumergroup", mcp.Required(), mcp.Description("消费组名称")),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			topic := getTopicFilter(req)
			group, _ := getString(req, "consumergroup")
			return helper.multiQueryResult(ctx, fmt.Sprintf("消费组 %s 详情", group), map[string]string{
				"group_consume_qps":     fmt.Sprintf(`sum(delta(kafka_consumergroup_current_offset{consumergroup="%s",cluster="%s",strimzi_io_cluster="%s"}[60s])/60)`, group, c, sc),
				"group_lag":             fmt.Sprintf(`sum(kafka_consumergroup_lag{cluster="%s",strimzi_io_cluster="%s",consumergroup="%s"})`, c, sc, group),
				"group_topic_qps":       fmt.Sprintf(`sum(delta(kafka_consumergroup_current_offset{consumergroup="%s",cluster="%s",topic=~"%s",strimzi_io_cluster="%s"}[90s])/90) by (topic)`, group, c, topic, sc),
				"group_topic_lag":       fmt.Sprintf(`sum(kafka_consumergroup_lag{cluster="%s",strimzi_io_cluster="%s",consumergroup="%s",topic=~"%s"}) by (topic)`, c, sc, group, topic),
				"group_partition_offset": fmt.Sprintf(`kafka_consumergroup_current_offset{cluster="%s",namespace="%s",strimzi_io_cluster="%s",consumergroup="%s"}`, c, ns, sc, group),
			})
		},
	)
}