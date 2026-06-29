package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerBrokerJVM(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_broker_jvm",
mcp.WithDescription(`【Broker JVM 稳定性诊断】GC 卡顿直接影响 Kafka 可用性：
1. 堆内存使用量、最大值
2. Young / Old GC 次数与耗时
3. Full GC 频繁 → Broker 假死、被踢出 ISR、响应超时
4. GC 暂停 >500ms → 生产/消费请求大量失败
用于诊断：Broker 卡顿、延迟高、节点掉线、ISR 频繁变动`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka Broker JVM", map[string]string{
				"jvm_memory_used": fmt.Sprintf(`jvm_memory_bytes_used{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}`, c, ns, sc),
				"jvm_memory_max":  fmt.Sprintf(`jvm_memory_bytes_max{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}`, c, ns, sc),
				"gc_time":         fmt.Sprintf(`rate(jvm_gc_collection_seconds_sum{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}[5m])`, c, ns, sc),
				"gc_count":        fmt.Sprintf(`rate(jvm_gc_collection_seconds_count{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}[5m])`, c, ns, sc),
			})
		},
	)
}