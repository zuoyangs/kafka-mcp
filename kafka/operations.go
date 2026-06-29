package kafka

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/IBM/sarama"
)

// TopicInfo holds topic metadata.
type TopicInfo struct {
	Name       string            `json:"name"`
	Partitions []PartitionInfo   `json:"partitions"`
	Config     map[string]string `json:"config,omitempty"`
}

// PartitionInfo holds partition metadata.
type PartitionInfo struct {
	ID       int32   `json:"id"`
	Leader   int32   `json:"leader"`
	Replicas []int32 `json:"replicas"`
	ISR      []int32 `json:"isr"`
}

// BrokerInfo holds broker metadata.
type BrokerInfo struct {
	ID   int32  `json:"id"`
	Addr string `json:"addr"`
}

// ConsumerGroupInfo holds consumer group metadata.
type ConsumerGroupInfo struct {
	GroupID  string `json:"group_id"`
	State    string `json:"state"`
	Protocol string `json:"protocol"`
	Members  int    `json:"members"`
}

// ProduceResult holds the result of producing a message.
type ProduceResult struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
}

// ConsumeResult holds consumed messages.
type ConsumeResult struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Offset    int64  `json:"offset"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	Timestamp string `json:"timestamp"`
}

func (c *Client) brokers() []string { return c.cfg.Brokers }

func (c *Client) newAdmin() (sarama.ClusterAdmin, error) {
	return sarama.NewClusterAdmin(c.brokers(), c.sarCfg)
}

func (c *Client) ListTopics(filter string) ([]TopicInfo, error) {
	admin, err := c.newAdmin()
	if err != nil {
		return nil, fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()

	topics, err := admin.ListTopics()
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	names := make([]string, 0, len(topics))
	for name := range topics {
		names = append(names, name)
	}

	// Filter topics by keyword (case-insensitive contains)
	if filter != "" {
		lowerFilter := strings.ToLower(filter)
		filtered := make([]string, 0)
		for _, name := range names {
			if strings.Contains(strings.ToLower(name), lowerFilter) {
				filtered = append(filtered, name)
			}
		}
		names = filtered
	}

	metadata, err := admin.DescribeTopics(names)
	if err != nil {
		var result []TopicInfo
		for name := range topics {
			result = append(result, TopicInfo{Name: name})
		}
		return result, nil
	}

	var result []TopicInfo
	for _, md := range metadata {
		if md.Err != sarama.ErrNoError {
			continue
		}
		ti := TopicInfo{Name: md.Name}
		for _, p := range md.Partitions {
			ti.Partitions = append(ti.Partitions, PartitionInfo{
				ID: p.ID, Leader: p.Leader, Replicas: p.Replicas, ISR: p.Isr,
			})
		}
		result = append(result, ti)
	}
	return result, nil
}

func (c *Client) DescribeTopic(topic string) (*TopicInfo, error) {
	admin, err := c.newAdmin()
	if err != nil {
		return nil, fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()

	metadata, err := admin.DescribeTopics([]string{topic})
	if err != nil {
		return nil, fmt.Errorf("describe topic: %w", err)
	}
	if len(metadata) == 0 {
		return nil, fmt.Errorf("topic %q not found", topic)
	}
	md := metadata[0]
	if md.Err != sarama.ErrNoError {
		return nil, fmt.Errorf("topic error: %s", md.Err.Error())
	}

	ti := &TopicInfo{Name: md.Name}
	for _, p := range md.Partitions {
		ti.Partitions = append(ti.Partitions, PartitionInfo{
			ID: p.ID, Leader: p.Leader, Replicas: p.Replicas, ISR: p.Isr,
		})
	}

	entries, err := admin.DescribeConfig(sarama.ConfigResource{Type: sarama.TopicResource, Name: topic})
	if err == nil {
		ti.Config = make(map[string]string)
		for _, e := range entries {
			ti.Config[e.Name] = e.Value
		}
	}
	return ti, nil
}

func (c *Client) CreateTopic(name string, partitions int32, replication int16, configs map[string]string) error {
	admin, err := c.newAdmin()
	if err != nil {
		return fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()

	detail := &sarama.TopicDetail{NumPartitions: partitions, ReplicationFactor: replication}
	if len(configs) > 0 {
		entries := make(map[string]*string)
		for k, v := range configs {
			val := v
			entries[k] = &val
		}
		detail.ConfigEntries = entries
	}
	return admin.CreateTopic(name, detail, false)
}

func (c *Client) DeleteTopic(name string) error {
	admin, err := c.newAdmin()
	if err != nil {
		return fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()
	return admin.DeleteTopic(name)
}

func (c *Client) ListBrokers() ([]BrokerInfo, error) {
	client, err := sarama.NewClient(c.brokers(), c.sarCfg)
	if err != nil {
		return nil, fmt.Errorf("create client: %w", err)
	}
	defer client.Close()

	var result []BrokerInfo
	for _, b := range client.Brokers() {
		result = append(result, BrokerInfo{ID: b.ID(), Addr: b.Addr()})
	}
	return result, nil
}

func (c *Client) ListConsumerGroups() ([]ConsumerGroupInfo, error) {
	admin, err := c.newAdmin()
	if err != nil {
		return nil, fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()

	groups, err := admin.ListConsumerGroups()
	if err != nil {
		return nil, fmt.Errorf("list consumer groups: %w", err)
	}

	groupIDs := make([]string, 0, len(groups))
	for id := range groups {
		groupIDs = append(groupIDs, id)
	}
	if len(groupIDs) == 0 {
		return nil, nil
	}

	descriptions, err := admin.DescribeConsumerGroups(groupIDs)
	if err != nil {
		var result []ConsumerGroupInfo
		for id, proto := range groups {
			result = append(result, ConsumerGroupInfo{GroupID: id, Protocol: proto})
		}
		return result, nil
	}

	var result []ConsumerGroupInfo
	for _, d := range descriptions {
		result = append(result, ConsumerGroupInfo{
			GroupID: d.GroupId, State: d.State, Protocol: d.ProtocolType, Members: len(d.Members),
		})
	}
	return result, nil
}

func (c *Client) DescribeConsumerGroup(groupID string) (*ConsumerGroupInfo, error) {
	admin, err := c.newAdmin()
	if err != nil {
		return nil, fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()

	descriptions, err := admin.DescribeConsumerGroups([]string{groupID})
	if err != nil {
		return nil, fmt.Errorf("describe consumer group: %w", err)
	}
	if len(descriptions) == 0 {
		return nil, fmt.Errorf("consumer group %q not found", groupID)
	}
	d := descriptions[0]
	return &ConsumerGroupInfo{
		GroupID: d.GroupId, State: d.State, Protocol: d.ProtocolType, Members: len(d.Members),
	}, nil
}

func (c *Client) DeleteConsumerGroup(groupID string) error {
	admin, err := c.newAdmin()
	if err != nil {
		return fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()
	return admin.DeleteConsumerGroup(groupID)
}

func (c *Client) ProduceMessage(topic, key, value string) (*ProduceResult, error) {
	producer, err := sarama.NewSyncProducer(c.brokers(), c.sarCfg)
	if err != nil {
		return nil, fmt.Errorf("create producer: %w", err)
	}
	defer producer.Close()

	msg := &sarama.ProducerMessage{Topic: topic, Value: sarama.StringEncoder(value)}
	if key != "" {
		msg.Key = sarama.StringEncoder(key)
	}
	partition, offset, err := producer.SendMessage(msg)
	if err != nil {
		return nil, fmt.Errorf("send message: %w", err)
	}
	return &ProduceResult{Topic: topic, Partition: partition, Offset: offset}, nil
}

func (c *Client) ConsumeMessages(_ context.Context, topic string, partition int32, offset int64, limit int) ([]ConsumeResult, error) {
	consumer, err := sarama.NewConsumer(c.brokers(), c.sarCfg)
	if err != nil {
		return nil, fmt.Errorf("create consumer: %w", err)
	}
	defer consumer.Close()

	pc, err := consumer.ConsumePartition(topic, partition, offset)
	if err != nil {
		return nil, fmt.Errorf("consume partition: %w", err)
	}
	defer pc.Close()

	var results []ConsumeResult
	timeout := time.After(10 * time.Second)
	for i := 0; i < limit; i++ {
		select {
		case msg := <-pc.Messages():
			results = append(results, ConsumeResult{
				Topic: msg.Topic, Partition: msg.Partition, Offset: msg.Offset,
				Key: string(msg.Key), Value: string(msg.Value),
				Timestamp: msg.Timestamp.Format(time.RFC3339),
			})
		case <-timeout:
			return results, nil
		}
	}
	return results, nil
}

func (c *Client) GetTopicOffsets(topic string) (map[int32]int64, error) {
	client, err := sarama.NewClient(c.brokers(), c.sarCfg)
	if err != nil {
		return nil, fmt.Errorf("create client: %w", err)
	}
	defer client.Close()

	partitions, err := client.Partitions(topic)
	if err != nil {
		return nil, fmt.Errorf("get partitions: %w", err)
	}
	offsets := make(map[int32]int64)
	for _, p := range partitions {
		off, err := client.GetOffset(topic, p, sarama.OffsetNewest)
		if err != nil {
			return nil, fmt.Errorf("get offset for partition %d: %w", p, err)
		}
		offsets[p] = off
	}
	return offsets, nil
}

// ClusterOverview holds summary info about a Kafka cluster.
type ClusterOverview struct {
	ClusterName      string   `json:"cluster_name"`
	ConfigVersion    string   `json:"config_version"`
	DetectedVersion  string   `json:"detected_version"`
	BrokerCount      int      `json:"broker_count"`
	BrokerAddresses  []string `json:"broker_addresses"`
	TopicCount       int      `json:"topic_count"`
	TotalPartitions  int      `json:"total_partitions"`
}

// detectKafkaVersion probes a broker's ApiVersions to infer the Kafka version.
func detectKafkaVersion(broker *sarama.Broker, cfg *sarama.Config) string {
	if err := broker.Open(cfg); err != nil && err != sarama.ErrAlreadyConnected {
		return "unknown"
	}

	resp, err := broker.ApiVersions(&sarama.ApiVersionsRequest{})
	if err != nil {
		return "unknown"
	}

	// Map max supported API key versions to Kafka releases.
	// Key 3 = Metadata, Key 0 = Produce — their max versions indicate the broker version.
	apiMax := make(map[int16]int16)
	for _, v := range resp.ApiKeys {
		apiMax[v.ApiKey] = v.MaxVersion
	}

	// Produce API (key 0) max version mapping:
	//   v7 = Kafka 2.1+, v8 = Kafka 2.3+, v9 = Kafka 2.7+
	// Fetch API (key 1) max version mapping:
	//   v11 = Kafka 2.1+, v12 = Kafka 2.3+, v13 = Kafka 2.7+
	// ListOffsets API (key 2):
	//   v5 = Kafka 2.2+, v6 = Kafka 2.7+
	// We use a combination to narrow it down.

	produceMax := apiMax[0]
	listOffsetsMax := apiMax[2]

	switch {
	case produceMax >= 9:
		return ">= 2.7"
	case produceMax >= 8:
		if listOffsetsMax >= 6 {
			return ">= 2.7"
		}
		return ">= 2.3"
	case produceMax >= 7:
		if listOffsetsMax >= 5 {
			return ">= 2.2"
		}
		return ">= 2.1"
	case produceMax >= 6:
		return ">= 2.0"
	case produceMax >= 5:
		return ">= 1.0"
	default:
		return fmt.Sprintf("< 1.0 (produce_api_v%d)", produceMax)
	}
}

// GetClusterOverview returns a high-level summary of the cluster.
func (c *Client) GetClusterOverview() (*ClusterOverview, error) {
	client, err := sarama.NewClient(c.brokers(), c.sarCfg)
	if err != nil {
		return nil, fmt.Errorf("create client: %w", err)
	}
	defer client.Close()

	brokers := client.Brokers()
	addrs := make([]string, 0, len(brokers))
	for _, b := range brokers {
		addrs = append(addrs, b.Addr())
	}

	// Detect actual version from first reachable broker
	detected := "unknown"
	for _, b := range brokers {
		if v := detectKafkaVersion(b, c.sarCfg); v != "unknown" {
			detected = v
			break
		}
	}

	topics, err := client.Topics()
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	totalPartitions := 0
	for _, t := range topics {
		parts, err := client.Partitions(t)
		if err == nil {
			totalPartitions += len(parts)
		}
	}

	return &ClusterOverview{
		ClusterName:     c.Name,
		ConfigVersion:   c.cfg.KafkaVersion,
		DetectedVersion: detected,
		BrokerCount:     len(brokers),
		BrokerAddresses: addrs,
		TopicCount:      len(topics),
		TotalPartitions: totalPartitions,
	}, nil
}

// TopicDetail holds detailed stats for a single topic.
type TopicDetail struct {
	Name              string `json:"name"`
	Partitions        int    `json:"partitions"`
	ReplicationFactor int    `json:"replication_factor"`
	OutOfSyncReplicas int    `json:"out_of_sync_replicas"`
	MessageCount      int64  `json:"message_count"`
	SizeBytes         int64  `json:"size_bytes"`
	SizeHuman         string `json:"size_human"`
}

// ListTopicDetails returns detailed stats for all topics (or filtered by keyword).
func (c *Client) ListTopicDetails(filter string) ([]TopicDetail, error) {
	client, err := sarama.NewClient(c.brokers(), c.sarCfg)
	if err != nil {
		return nil, fmt.Errorf("create client: %w", err)
	}
	defer client.Close()

	admin, err := c.newAdmin()
	if err != nil {
		return nil, fmt.Errorf("create admin: %w", err)
	}
	defer admin.Close()

	topics, err := client.Topics()
	if err != nil {
		return nil, fmt.Errorf("list topics: %w", err)
	}

	// Filter topics containing the search string (case-insensitive, matches anywhere in the name)
	// e.g. filter "ecs" matches "bff-ecs", "bff-ecs-ali-ack", "ecs-log"
	if filter != "" {
		lowerFilter := strings.ToLower(filter)
		var filtered []string
		for _, t := range topics {
			if strings.Contains(strings.ToLower(t), lowerFilter) {
				filtered = append(filtered, t)
			}
		}
		topics = filtered
	}

	// Get metadata for all (possibly filtered) topics
	metadata, err := admin.DescribeTopics(topics)
	if err != nil {
		return nil, fmt.Errorf("describe topics: %w", err)
	}

	// Build a map for quick lookup
	metaMap := make(map[string]*sarama.TopicMetadata)
	for _, md := range metadata {
		metaMap[md.Name] = md
	}

	var results []TopicDetail
	for _, topicName := range topics {
		md, ok := metaMap[topicName]
		if !ok || md.Err != sarama.ErrNoError {
			continue
		}

		partCount := len(md.Partitions)
		replicationFactor := 0
		outOfSync := 0

		for _, p := range md.Partitions {
			if len(p.Replicas) > replicationFactor {
				replicationFactor = len(p.Replicas)
			}
			// Out of sync = replicas not in ISR
			outOfSync += len(p.Replicas) - len(p.Isr)
		}

		// Calculate message count: newest offset - oldest offset per partition
		var totalMessages int64
		for _, p := range md.Partitions {
			newest, err := client.GetOffset(topicName, p.ID, sarama.OffsetNewest)
			if err != nil {
				continue
			}
			oldest, err := client.GetOffset(topicName, p.ID, sarama.OffsetOldest)
			if err != nil {
				continue
			}
			totalMessages += newest - oldest
		}

		// Get log dir size via DescribeLogDirs (Kafka 1.0+)
		var totalSize int64
		brokerIDs := make([]int32, 0)
		for _, b := range client.Brokers() {
			brokerIDs = append(brokerIDs, b.ID())
		}

		for _, bid := range brokerIDs {
			logDirs, err := admin.DescribeLogDirs([]int32{bid})
			if err != nil {
				continue
			}
			for _, dirs := range logDirs {
				for _, dir := range dirs {
					for _, t := range dir.Topics {
						if t.Topic == topicName {
							for _, p := range t.Partitions {
								totalSize += p.Size
							}
						}
					}
				}
			}
		}

		results = append(results, TopicDetail{
			Name:              topicName,
			Partitions:        partCount,
			ReplicationFactor: replicationFactor,
			OutOfSyncReplicas: outOfSync,
			MessageCount:      totalMessages,
			SizeBytes:         totalSize,
			SizeHuman:         humanSize(totalSize),
		})
	}

	// Sort by size descending
	sortTopicDetails(results)
	return results, nil
}

func humanSize(bytes int64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
		TB = GB * 1024
	)
	switch {
	case bytes >= TB:
		return fmt.Sprintf("%.1f TB", float64(bytes)/float64(TB))
	case bytes >= GB:
		return fmt.Sprintf("%.1f GB", float64(bytes)/float64(GB))
	case bytes >= MB:
		return fmt.Sprintf("%.1f MB", float64(bytes)/float64(MB))
	case bytes >= KB:
		return fmt.Sprintf("%.1f KB", float64(bytes)/float64(KB))
	default:
		return fmt.Sprintf("%d B", bytes)
	}
}

func sortTopicDetails(details []TopicDetail) {
	for i := 0; i < len(details); i++ {
		for j := i + 1; j < len(details); j++ {
			if details[j].SizeBytes > details[i].SizeBytes {
				details[i], details[j] = details[j], details[i]
			}
		}
	}
}
