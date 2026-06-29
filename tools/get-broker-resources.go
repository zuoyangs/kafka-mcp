package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerBrokerResources(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_broker_resources",
			mcp.WithDescription(`【Broker 资源水位诊断】CPU/内存/磁盘/句柄耗尽预警：
1. CPU 使用率 >80% → 集群处理能力下降
2. 内存使用过高 → OOM 风险
3. 磁盘使用率 >85% → 必须扩容，否则集群只读
4. 文件句柄满 → Broker 直接拒绝连接
用于定位：Broker 卡顿、宕机、拒绝服务、性能瓶颈`),
			clusterParam(),
			strimziParam(),
			nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Kafka Broker 资源", map[string]string{
				"cpu_usage":        fmt.Sprintf(`sum(rate(process_cpu_seconds_total{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}[5m])) by (kubernetes_pod_name) * 100`, c, ns, sc),
				"memory_used":      fmt.Sprintf(`sum(container_memory_working_set_bytes{cluster="%s",namespace="%s",pod=~"%s-kafka-.*",container="kafka"}) by (pod)`, c, ns, sc),
				"disk_usage_pct":    fmt.Sprintf(`(sum(kubelet_volume_stats_used_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}) by (persistentvolumeclaim)) / (sum(kubelet_volume_stats_capacity_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}) by (persistentvolumeclaim))`, c, ns, sc, c, ns, sc),
				"disk_used_bytes":   fmt.Sprintf(`sum(kubelet_volume_stats_used_bytes{cluster="%s",namespace="%s",persistentvolumeclaim=~"data.*%s-kafka-.*"}) by (persistentvolumeclaim)`, c, ns, sc),
				"open_files":        fmt.Sprintf(`process_open_fds{cluster="%s",namespace="%s",strimzi_io_cluster="%s",strimzi_io_kind="Kafka"}`, c, ns, sc),
			})
		},
	)
}