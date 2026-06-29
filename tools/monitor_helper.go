package tools

import (
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"kafka-mcp-server/thanos"
)

// monitorHelper 用于所有 Kafka 监控指标查询（Prometheus/Thanos）
type monitorHelper struct {
	thanos *thanos.Client
}

// newMonitorHelper creates a monitor helper backed by Thanos.
func newMonitorHelper(tc *thanos.Client) *monitorHelper {
	return &monitorHelper{thanos: tc}
}

// multiQueryResult executes multiple PromQL queries via Thanos and returns formatted results.
func (h *monitorHelper) multiQueryResult(
	ctx context.Context,
	title string,
	queries map[string]string,
) (*mcp.CallToolResult, error) {
	output := fmt.Sprintf("%s\n\n", title)
	for name, query := range queries {
		result, err := h.thanos.Query(ctx, query)
		if err != nil {
			output += fmt.Sprintf("❌ %s 查询失败: %v\n", name, err)
			continue
		}
		if result.Status != "success" {
			output += fmt.Sprintf("❌ %s: Thanos returned status=%s error=%s\n", name, result.Status, result.Error)
			continue
		}
		output += fmt.Sprintf("✅ %s\n%s\n\n", name, formatQueryResult(result))
	}
	return toolResultText(output), nil
}

func formatQueryResult(r *thanos.QueryResult) string {
	if r.Data == nil {
		return "(no data)"
	}
	switch r.Data.ResultType {
	case "vector":
		items, ok := r.Data.Result.([]interface{})
		if !ok || len(items) == 0 {
			return "(no results)"
		}
		var lines []string
		for i, item := range items {
			if i >= 20 {
				lines = append(lines, fmt.Sprintf("... and %d more", len(items)-20))
				break
			}
			lines = append(lines, fmt.Sprintf("  %v", item))
		}
		return joinLines(lines...)
	case "matrix":
		return fmt.Sprintf("(time series: %d series)", len(toInterfaceSlice(r.Data.Result)))
	case "scalar":
		return fmt.Sprintf("%v", r.Data.Result)
	default:
		return fmt.Sprintf("%v", r.Data.Result)
	}
}

func toInterfaceSlice(v interface{}) []interface{} {
	if s, ok := v.([]interface{}); ok {
		return s
	}
	return nil
}

func joinLines(parts ...string) string {
	result := ""
	for _, p := range parts {
		result += p + "\n"
	}
	return result
}

// ------------------------------
// 监控工具公共参数
// ------------------------------

func nsParam() mcp.ToolOption {
	return mcp.WithString("namespace",
		mcp.Description("Kubernetes 命名空间（默认 kafka）"),
	)
}

func strimziParam() mcp.ToolOption {
	return mcp.WithString("strimzi_cluster",
		mcp.Description("Strimzi Kafka 集群名称"),
	)
}

func topicParam() mcp.ToolOption {
	return mcp.WithString("topic",
		mcp.Description("Topic 名称，支持正则匹配"),
	)
}

func brokerParam() mcp.ToolOption {
	return mcp.WithString("broker",
		mcp.Description("Broker 标识，支持正则"),
	)
}

func groupParam() mcp.ToolOption {
	return mcp.WithString("group",
		mcp.Description("消费组 ID，支持正则"),
	)
}

// ------------------------------
// 监控工具公共函数
// ------------------------------

func getMonitorArgs(req mcp.CallToolRequest) (cluster, ns, strimziCluster string) {
	cluster, _ = getString(req, "cluster")
	ns, _ = getString(req, "namespace")
	if ns == "" {
		ns = "kafka"
	}
	strimziCluster, _ = getString(req, "strimzi_cluster")
	return
}

func getTopicFilter(req mcp.CallToolRequest) string {
	topic, _ := getString(req, "topic")
	if topic == "" {
		return ".*"
	}
	return topic
}

func getBrokerFilter(req mcp.CallToolRequest, sc string) string {
	broker, _ := getString(req, "broker")
	if broker == "" {
		return sc + "-kafka-.*"
	}
	return broker
}

func getGroupFilter(req mcp.CallToolRequest) string {
	group, _ := getString(req, "group")
	if group == "" {
		return ".*"
	}
	return group
}