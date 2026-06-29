package tools

import (
	"context"
	"fmt"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerConsumerLag(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_consumer_lag",
			mcp.WithDescription(`【消费积压深度分析】查询消费组+Topic维度的消费积压(Lag)、消费QPS、当前Offset，重点诊断：
1. 支持查询【分区级 Lag】，判断是否单个分区堵塞
2. 消费组线程数 < Topic分区数 → 部分分区无法消费，Lag暴涨
3. 消费 QPS 是否匹配生产速度 → 整体堆积
4. 定位具体【消费组-Topic-分区】三级堆积根因
返回：分区级Lag、消费QPS、生产Offset、消费Offset，精准定位堵塞`),
			clusterParam(), strimziParam(), nsParam(), topicParam(), groupParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			topic := getTopicFilter(req)
			group := getGroupFilter(req)

			return helper.multiQueryResult(ctx, "Kafka 消费积压（分区级深度诊断）", map[string]string{
				"lag_by_group_topic":    	fmt.Sprintf(`sum(kafka_consumergroup_lag{cluster="%s",strimzi_io_cluster="%s",consumergroup=~"%s",topic=~"%s"}) by (consumergroup, topic)`, c, sc, group, topic),
				"consume_qps_by_group":  	fmt.Sprintf(`sum(delta(kafka_consumergroup_current_offset{consumergroup=~"%s",cluster="%s",topic=~"%s",strimzi_io_cluster="%s"}[60s])/60) by (consumergroup)`, group, c, topic, sc),
				"consume_qps_by_topic":  	fmt.Sprintf(`sum(delta(kafka_consumergroup_current_offset{consumergroup=~"%s",cluster="%s",topic=~"%s",strimzi_io_cluster="%s"}[90s])/90) by (consumergroup, topic)`, group, c, topic, sc),
				"current_offset":        	fmt.Sprintf(`sum by (consumergroup)(kafka_consumergroup_current_offset{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"partition_lag_details": 	fmt.Sprintf(`kafka_consumergroup_lag{cluster="%s",strimzi_io_cluster="%s",consumergroup=~"%s",topic=~"%s"}`, c, sc, group, topic),
				"partition_current_offset":	fmt.Sprintf(`kafka_consumergroup_current_offset{cluster="%s",strimzi_io_cluster="%s",consumergroup=~"%s",topic=~"%s"}`, c, sc, group, topic),
				"partition_log_end_offset":	fmt.Sprintf(`kafka_topic_partition_current_offset{cluster="%s",strimzi_io_cluster="%s",topic=~"%s"}`, c, sc, topic),
			})
		},
	)
}