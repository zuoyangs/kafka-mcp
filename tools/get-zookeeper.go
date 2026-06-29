package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

func registerZookeeper(s *server.MCPServer, helper *monitorHelper) {
	s.AddTool(
		mcp.NewTool("kafka_monitor_zookeeper",
mcp.WithDescription(`【ZooKeeper 健康诊断】Kafka 心脏监护，ZK 挂则集群挂：
1. 连接数是否正常
2. 未完成请求（堆积）
3. 请求延迟（Latency）
4. ZNode 数量、Watch 数量
用于诊断：ZK 过载、延迟、假死、Kafka 元数据同步异常`),			clusterParam(), strimziParam(), nsParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, ns, sc := getMonitorArgs(req)
			return helper.multiQueryResult(ctx, "Zookeeper 监控", map[string]string{
				"zk_connections":    fmt.Sprintf(`zookeeper_numaliveconnections{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"zk_outstanding_req": fmt.Sprintf(`zookeeper_outstandingrequests{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"zk_avg_latency":   fmt.Sprintf(`zookeeper_avgrequestlatency{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"zk_znode_count":   fmt.Sprintf(`zookeeper_inmemorydatatree_nodecount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
				"zk_watch_count":   fmt.Sprintf(`zookeeper_inmemorydatatree_watchcount{cluster="%s",namespace="%s",strimzi_io_cluster="%s"}`, c, ns, sc),
			})
		},
	)
}