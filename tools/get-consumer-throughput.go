package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerConsumerThroughput(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_consumer_throughput",
mcp.WithDescription(`【消费吞吐能力评估】消费是否跟得上生产、是否需要扩容：
1. 消费组消费 QPS
2. 总 Lag、分 Topic Lag
3. 生产速度 VS 消费速度对比
4. 自动判断：消费能力不足 → 需扩容
用于定位：消费瓶颈、业务延迟、扩容时机、消费者配置不合理`),			clusterParam(), strimziParam(), nsParam(), groupParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			group := getGroupFilter(req)
			return helper.multiQueryResult(ctx, "Kafka 消费者吞吐评估", map[string]string{
				"consume_qps_by_group":  fmt.Sprintf(`sum(delta(kafka_consumergroup_current_offset{consumergroup=~"%s",cluster="%s",strimzi_io_cluster="%s"}[60s])/60) by (consumergroup)`, group, c, sc),
				"lag_by_group":          fmt.Sprintf(`sum(kafka_consumergroup_lag{cluster="%s",strimzi_io_cluster="%s",consumergroup=~"%s"}) by (consumergroup)`, c, sc, group),
				"lag_by_group_topic":    fmt.Sprintf(`sum(kafka_consumergroup_lag{cluster="%s",strimzi_io_cluster="%s",consumergroup=~"%s"}) by (consumergroup, topic)`, c, sc, group),
				"produce_rate_by_topic": fmt.Sprintf(`sum(irate(kafka_server_brokertopicmetrics_messagesin_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",topic!=""}[5m])) by (topic)`, c, ns, sc),
				"consume_qps_by_topic":  fmt.Sprintf(`sum(delta(kafka_consumergroup_current_offset{consumergroup=~"%s",cluster="%s",strimzi_io_cluster="%s"}[90s])/90) by (consumergroup, topic)`, group, c, sc),
			})
		},
	)
}