package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerBrokerLog(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_broker_log",
mcp.WithDescription(`【Broker 分区与日志存储诊断】分区分布、日志增长、磁盘健康：
1. Leader 分区分布是否均匀（避免热点 Broker）
2. 总分区数是否合理
3. Log Size 磁盘占用
4. Log Flush 性能
用于定位：流量热点、分区倾斜、磁盘暴涨、日志刷盘延迟`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka Broker 分区与日志", map[string]string{
				"leader_count":   fmt.Sprintf(`kafka_server_replicamanager_leadercount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"partition_count": fmt.Sprintf(`kafka_server_replicamanager_partitioncount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"log_size":       fmt.Sprintf(`kafka_log_log_size{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"log_flush_rate": fmt.Sprintf(`kafka_log_logflushstats_logflushrateandtimems{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
			})
		},
	)
}