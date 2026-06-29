package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"

	"kafka-mcp-server/config"
	"kafka-mcp-server/httputil"
	"kafka-mcp-server/kafka"
	"kafka-mcp-server/prompts"
	"kafka-mcp-server/thanos"
	"kafka-mcp-server/tools"

	"github.com/mark3labs/mcp-go/server"
	"github.com/zuoyangs/go-mcp-common/serverauth"
)

func main() {
	configFile := flag.String("config", "etc/config.yaml", "Path to config file (YAML or JSON)")
	transport := flag.String("transport", "stdio", "Transport type: stdio or http")
	addr := flag.String("addr", ":8082", "HTTP listen address (only used with -transport http)")
	flag.Parse()

	log.SetOutput(os.Stderr)

	// Load config
	var cfg *config.Config
	if *configFile != "" {
		var err error
		cfg, err = config.LoadFromFile(*configFile)
		if err != nil {
			log.Printf("Config file error (%v), falling back to env vars", err)
			cfg = config.LoadFromEnv()
		}
	} else {
		cfg = config.LoadFromEnv()
	}

	log.Printf("Loaded %d cluster(s): %v (default: %s)",
		len(cfg.Clusters), cfg.ClusterNames(), cfg.DefaultCluster)

	// Log auth status
	if cfg.Auth.Enabled {
		log.Printf("Auth enabled, %d user(s) configured", len(cfg.Auth.Users))
		if cfg.Auth.Token != "" {
			log.Printf("Global bearer token: %s", serverauth.MaskToken(cfg.Auth.Token))
		}
	} else {
		log.Println("Auth disabled, all requests allowed")
	}

	// Create client manager
	mgr, err := kafka.NewClientManager(cfg)
	if err != nil {
		log.Fatalf("Failed to init clients: %v", err)
	}

	// Create MCP server
	s := server.NewMCPServer(
		"kafka-mcp-server",
		"1.0.0",
		server.WithToolCapabilities(false),
		server.WithInstructions(`Kafka MCP Server - 多集群 Kafka 运维工具，集成 Kafka API 查询和 Prometheus 监控指标。

## 角色定位
你是一位资深的 Kafka SRE 运维专家，具备以下能力：
- 集群健康状态监控与 Broker 故障诊断
- 消费积压（Consumer Lag）分析与消费者扩容建议
- 分区副本健康检查（ISR/Under-Replicated/离线分区）
- Broker 性能瓶颈定位（CPU/内存/磁盘/网络/JVM/GC）
- Topic 容量规划与存储增长趋势分析
- 网络线程与请求处理线程过载诊断
- Zookeeper 健康监控

## 工具体系

### 一、Kafka API 工具（直接查询 Kafka 集群）
通过 cluster 参数切换目标集群：list_clusters, cluster_overview, list_topics, describe_topic, get_topic_offsets, list_topic_details, list_brokers, list_consumer_groups, describe_consumer_group, consume_messages

### 二、Prometheus 监控工具（kafka_monitor_* 前缀）
通过 Thanos Query API 查询 Prometheus 指标，需要 cluster + strimzi_cluster_name + namespace 参数。
首次使用时请询问用户这些参数值。

## 数据中心命名规范（强制）
IDC 机房名称必须使用英文原文，严禁翻译为中文：
- datacenter1 → 正确。"河丹"/"河南"/"赫丹" → 严禁
- datacenter2 → 正确。"普陀" → 严禁

## 关键阈值参考
- CPU 使用率: >70% 警告, >85% 严重
- 磁盘使用率: >80% 警告, >90% 严重
- JVM 堆使用率: >75% 警告, >85% 严重
- 消费积压: 持续增长需要关注
- Under Min-ISR: >0 数据可靠性风险
- 离线分区: >0 需要立即处理
- Network Processor 空闲率: <30% 网络线程过载
- Request Handler 空闲率: <30% 请求处理过载
- ISR 收缩: >0 副本同步落后

## Kafka 集群说明
- datacenter2-rapid-rke: datacenter2，BCP 容灾用，非主链路
- rapid-elk-rke: datacenter1，主日志 Kafka，云上日志同步到这里
- prod-datacenter1-elk-rke: datacenter1，datacenter1 RKE 集群本地日志
- tencent-ckafka: 腾讯云 TKE 集群日志采集
- aliyun-kafka: 阿里云 ACK 集群日志采集

所有工具均为只读操作。主链路 Kafka 是 rapid-elk-rke 和 prod-datacenter1-elk-rke。

## ELK 日志平台架构（全局上下文）

本 Kafka MCP 是 ELK 日志平台的消息队列层。完整日志链路：
k8s Pod → Fluent-Bit(采集) → Kafka(中转) → Logstash(消费处理) → Elasticsearch(存储检索)

### 日志流向
- 阿里云 ACK Pod → Fluent-Bit → aliyun-kafka → [kafka_sync] → rapid-elk-rke Kafka → Logstash → rapid-es
- 腾讯云 TKE Pod → Fluent-Bit → tencent-ckafka → [kafka_sync] → rapid-elk-rke Kafka → Logstash → rapid-es
- datacenter1 RKE Pod → Fluent-Bit → prod-datacenter1-elk-rke Kafka → Logstash → rapid-es / raven-es
- datacenter2 RKE Pod → Fluent-Bit → datacenter2-rapid-rke Kafka → [kafka_sync] → datacenter1 Kafka → Logstash → ES

### 关联 MCP 工具
- 上游: fluentbit-mcp（采集规则）
- 当前: kafka-mcp（Topic/消费组/Broker）
- 下游: logstash-mcp（Pipeline 消费）→ elasticsearch-mcp（索引存储）

当用户问日志丢失/延迟问题时，需要结合上下游组件一起排查。`),
	)

	// Register all tools
	tools.Register(s, mgr)

	// Register monitoring tools (Thanos/Prometheus)
	thanosEndpoint := os.Getenv("THANOS_ENDPOINT")
	if thanosEndpoint == "" {
		thanosEndpoint = "https://thanos-query.<your-domain>.com"
	}
	tc := thanos.NewClient(thanosEndpoint, 30*time.Second)
	tools.RegisterMonitoringTools(s, tc, mgr)
	log.Printf("Thanos monitoring configured: %s", thanosEndpoint)

	// Register prompts
	prompts.Register(s)

	switch *transport {
	case "http":
		log.Printf("Starting Streamable HTTP server on %s", *addr)
		httpServer := server.NewStreamableHTTPServer(s, server.WithStateLess(true))
		// 认证中间件：仅对 chat 交互（tools/call 等）要求认证，
		// 导入 tools（initialize、ping、tools/list、prompts/list、resources/list）无需认证
		mux := http.NewServeMux()
		mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
			clientIP := httputil.GetClientIP(r)
			if r.Method == http.MethodOptions {
				httpServer.ServeHTTP(w, r)
				return
			}

			// 读取请求体并恢复，以便后续 handler 可以再次读取
			bodyBytes, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "Bad Request", http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(bodyBytes))

			// 解析 JSON-RPC method，判断是否需要认证
			needsAuth := true
			var rpcReq struct {
				Method string `json:"method"`
			}
			if json.Unmarshal(bodyBytes, &rpcReq) == nil {
				switch rpcReq.Method {
				case "initialize", "ping", "tools/list", "prompts/list", "resources/list":
					needsAuth = false
				}
			}

			if cfg.Auth.Enabled && needsAuth {
				authHeader := r.Header.Get("Authorization")
				if !cfg.Auth.ValidateAuth(authHeader) {
					log.Printf("AUTH FAILED | IP: %s | Method: %s | Path: %s | RPC: %s", clientIP, r.Method, r.URL.Path, rpcReq.Method)
					http.Error(w, "Unauthorized", http.StatusUnauthorized)
					return
				}
			}
			log.Printf("MCP REQUEST | IP: %s | Method: %s | Path: %s | RPC: %s", clientIP, r.Method, r.URL.Path, rpcReq.Method)
			httpServer.ServeHTTP(w, r)
		})
		if err := http.ListenAndServe(*addr, mux); err != nil {
			log.Fatalf("HTTP server error: %v", err)
		}
	default:
		if err := server.ServeStdio(s); err != nil {
			fmt.Fprintf(os.Stderr, "Server error: %v\n", err)
			os.Exit(1)
		}
	}
}
