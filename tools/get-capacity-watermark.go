package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerCapacityWatermark(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_capacity_watermark",
mcp.WithDescription(`【磁盘容量水位与增长预测】磁盘满则集群只读：
1. 各 Broker 磁盘使用率
2. 已用、可用、总容量
3. LogSize / 磁盘总容量比
4. 1h / 24h 数据增长总量
用于预警：磁盘将在几小时内耗尽、容量扩容时机、异常增长 Topic`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka 容量水位", map[string]string{
				"disk_usage_pct_by_broker": fmt.Sprintf(`(kubelet_volume_stats_used_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}) / (kubelet_volume_stats_capacity_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"})`, c, ns, sc, c, ns, sc),
				"disk_used_by_broker":      fmt.Sprintf(`kubelet_volume_stats_used_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}`, c, ns, sc),
				"disk_avail_by_broker":     fmt.Sprintf(`kubelet_volume_stats_available_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}`, c, ns, sc),
				"disk_capacity_by_broker":  fmt.Sprintf(`kubelet_volume_stats_capacity_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}`, c, ns, sc),
				"log_disk_ratio":           fmt.Sprintf(`sum(kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}) / sum(kubelet_volume_stats_capacity_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"})`, c, ns, sc, c, ns, sc),
				"total_log_size":           fmt.Sprintf(`sum(kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s"})`, c, ns, sc),
				"log_increase_1h":          fmt.Sprintf(`sum(increase(kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[1h]))`, c, ns, sc),
				"log_increase_24h":         fmt.Sprintf(`sum(increase(kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}[24h]))`, c, ns, sc),
			})
		},
	)
}