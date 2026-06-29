package tools

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
	"kafka-mcp-server/kafka"
	"kafka-mcp-server/thanos"
)

// Register adds all Kafka tools to the MCP server.
func Register(s *server.MCPServer, mgr *kafka.ClientManager) {
	registerClusterTools(s, mgr)
	registerTopicTools(s, mgr)
	registerBrokerTools(s, mgr)
	registerConsumerGroupTools(s, mgr)
	registerConsumerTools(s, mgr)
}

func toJSON(v any) string {
	b, _ := json.MarshalIndent(v, "", "  ")
	return string(b)
}

const dataIntegrityReminder = "\n\n[IMPORTANT] 以上数据均来自实际工具查询结果。请严格基于上述返回数据进行分析和回答，严禁编造、捏造或虚构任何未在上述结果中出现的数据。如果数据不足以回答用户问题，请如实告知。"

func toolResultText(text string) *mcp.CallToolResult {
	return mcp.NewToolResultText(text + dataIntegrityReminder)
}

func toolResultError(text string) *mcp.CallToolResult {
	return mcp.NewToolResultError(text + "\n\n[IMPORTANT] 工具调用失败，请如实告知用户查询失败，严禁编造数据。")
}

func getString(req mcp.CallToolRequest, key string) (string, bool) {
	args, ok := req.Params.Arguments.(map[string]interface{})
	if !ok {
		return "", false
	}
	v, ok := args[key]
	if !ok || v == nil {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

func requireString(req mcp.CallToolRequest, key string) (string, error) {
	s, ok := getString(req, key)
	if !ok || s == "" {
		return "", fmt.Errorf("missing required parameter: %s", key)
	}
	return s, nil
}

func getFloat(req mcp.CallToolRequest, key string, def float64) float64 {
	args, ok := req.Params.Arguments.(map[string]interface{})
	if !ok {
		return def
	}
	v, ok := args[key]
	if !ok || v == nil {
		return def
	}
	switch n := v.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	case json.Number:
		f, _ := n.Float64()
		return f
	}
	return def
}

func getClient(mgr *kafka.ClientManager, req mcp.CallToolRequest) (*kafka.Client, error) {
	cluster, _ := getString(req, "cluster")
	return mgr.GetClient(cluster)
}

// clusterParam is the optional cluster parameter added to every tool.
func clusterParam() mcp.ToolOption {
	return mcp.WithString("cluster",
		mcp.Description("Kafka cluster name (optional, uses default cluster if omitted). Use list_clusters to see available clusters."),
	)
}

// --- Cluster Tools ---
func registerClusterTools(s *server.MCPServer, mgr *kafka.ClientManager) {
	s.AddTool(
		mcp.NewTool("list_clusters",
			mcp.WithDescription("List all configured Kafka clusters with connection info"),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return toolResultText(toJSON(mgr.ListClusters())), nil
		},
	)

	s.AddTool(
		mcp.NewTool("cluster_overview",
			mcp.WithDescription("Get cluster overview: kafka version, broker count & IPs, topic count, total partitions"),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			overview, err := c.GetClusterOverview()
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(overview)), nil
		},
	)
}

// --- Topic Tools ---
func registerTopicTools(s *server.MCPServer, mgr *kafka.ClientManager) {
	s.AddTool(
		mcp.NewTool("list_topics",
			mcp.WithDescription("List all Kafka topics with partition and replica info"),
			mcp.WithString("filter", mcp.Description("Optional keyword to filter topics (case-insensitive, matches anywhere in the topic name, e.g. 'ecs' or 'bff-ecs')")),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			filter, _ := getString(req, "filter")
			topics, err := c.ListTopics(filter)
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed to list topics: %v", err)), nil
			}
			return toolResultText(toJSON(topics)), nil
		},
	)

	s.AddTool(
		mcp.NewTool("describe_topic",
			mcp.WithDescription("Get detailed information about a specific Kafka topic including config"),
			mcp.WithString("topic", mcp.Required(), mcp.Description("Topic name")),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			topic, err := requireString(req, "topic")
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			info, err := c.DescribeTopic(topic)
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(info)), nil
		},
	)

	s.AddTool(
		mcp.NewTool("get_topic_offsets",
			mcp.WithDescription("Get the latest offset for each partition of a topic"),
			mcp.WithString("topic", mcp.Required(), mcp.Description("Topic name")),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			topic, err := requireString(req, "topic")
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			offsets, err := c.GetTopicOffsets(topic)
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(offsets)), nil
		},
	)

	s.AddTool(
		mcp.NewTool("list_topic_details",
			mcp.WithDescription("List all topics with detailed stats: partitions, replication factor, out-of-sync replicas, message count, and disk size. Sorted by size descending."),
			mcp.WithString("filter", mcp.Description("Optional keyword to filter topics (case-insensitive, matches anywhere in the topic name, e.g. 'ecs' or 'bff-ecs-ali')")),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			filter, _ := getString(req, "filter")
			details, err := c.ListTopicDetails(filter)
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(details)), nil
		},
	)
}

// --- Broker Tools ---
func registerBrokerTools(s *server.MCPServer, mgr *kafka.ClientManager) {
	s.AddTool(
		mcp.NewTool("list_brokers",
			mcp.WithDescription("List all brokers in the Kafka cluster"),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			brokers, err := c.ListBrokers()
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(brokers)), nil
		},
	)
}

// --- Consumer Group Tools ---
func registerConsumerGroupTools(s *server.MCPServer, mgr *kafka.ClientManager) {
	s.AddTool(
		mcp.NewTool("list_consumer_groups",
			mcp.WithDescription("List all consumer groups with state and member count"),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			groups, err := c.ListConsumerGroups()
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(groups)), nil
		},
	)

	s.AddTool(
		mcp.NewTool("describe_consumer_group",
			mcp.WithDescription("Get detailed information about a consumer group"),
			mcp.WithString("group_id", mcp.Required(), mcp.Description("Consumer group ID")),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			groupID, err := requireString(req, "group_id")
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			info, err := c.DescribeConsumerGroup(groupID)
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(info)), nil
		},
	)
}

// --- Consumer Tools ---
func registerConsumerTools(s *server.MCPServer, mgr *kafka.ClientManager) {
	s.AddTool(
		mcp.NewTool("consume_messages",
			mcp.WithDescription("Consume messages from a Kafka topic partition"),
			mcp.WithString("topic", mcp.Required(), mcp.Description("Topic to consume from")),
			mcp.WithNumber("partition", mcp.Description("Partition number (default: 0)")),
			mcp.WithNumber("offset", mcp.Description("Start offset (-1=newest, -2=oldest, default: -2)")),
			mcp.WithNumber("limit", mcp.Description("Max messages to consume (default: 10)")),
			clusterParam(),
		),
		func(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			c, err := getClient(mgr, req)
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			topic, err := requireString(req, "topic")
			if err != nil {
				return toolResultError(err.Error()), nil
			}
			partition := int32(getFloat(req, "partition", 0))
			offset := int64(getFloat(req, "offset", -2))
			limit := int(getFloat(req, "limit", 10))

			results, err := c.ConsumeMessages(ctx, topic, partition, offset, limit)
			if err != nil {
				return toolResultError(fmt.Sprintf("Failed: %v", err)), nil
			}
			return toolResultText(toJSON(results)), nil
		},
	)
}

// RegisterMonitoringTools adds all Prometheus/Thanos monitoring tools to the MCP server.
func RegisterMonitoringTools(s *server.MCPServer, tc *thanos.Client, mgr *kafka.ClientManager) {
	helper := newMonitorHelper(tc)
	registerKPIOverview(s, helper)
	registerTopicPartitions(s, helper)
	registerConsumerLag(s, helper)
	registerTopicNetwork(s, helper)
	registerTopicLogSize(s, helper)
	registerTopicTrafficTopN(s, helper)
	registerBrokerResources(s, helper)
	registerBrokerBalance(s, helper)
	registerBrokerNetwork(s, helper)
	registerBrokerJVM(s, helper)
	registerBrokerReplication(s, helper)
	registerBrokerLog(s, helper)
	registerConsumerThroughput(s, helper)
	registerRequestPerformance(s, helper)
	registerZookeeper(s, helper)
	registerCapacityWatermark(s, helper)
	registerCostOverview(s, helper)
	registerGroupDetail(s, helper)
	_ = mgr
}