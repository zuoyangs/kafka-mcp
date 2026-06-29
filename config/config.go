package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/IBM/sarama"
	"github.com/zuoyangs/go-mcp-common/serverauth"
	"gopkg.in/yaml.v3"
)

// AuthType defines the authentication method.
type AuthType string

const (
	AuthNone   AuthType = "none"
	AuthAPIKey AuthType = "apikey"
	AuthBearer AuthType = "bearer"
	AuthSCRAM  AuthType = "scram"
)

// ClusterConfig holds connection config for a single Kafka cluster.
type ClusterConfig struct {
	Brokers       []string `json:"brokers"       yaml:"brokers"`
	KafkaVersion  string   `json:"kafka_version" yaml:"kafka_version"`
	AuthType      AuthType `json:"auth_type"     yaml:"auth_type"`
	APIKey        string   `json:"api_key,omitempty"    yaml:"api_key"`
	APISecret     string   `json:"api_secret,omitempty" yaml:"api_secret"`
	BearerToken   string   `json:"bearer_token,omitempty" yaml:"bearer_token"`
	SASLMechanism string   `json:"sasl_mechanism,omitempty" yaml:"sasl_mechanism"`
	SASLUsername  string   `json:"sasl_username,omitempty" yaml:"sasl_username"`
	SASLPassword  string   `json:"sasl_password,omitempty" yaml:"sasl_password"`
	TLSEnabled    bool     `json:"tls_enabled,omitempty" yaml:"tls_enabled"`
	CACertFile    string   `json:"ca_cert_file,omitempty" yaml:"ca_cert_file"`
	CertFile      string   `json:"cert_file,omitempty"    yaml:"cert_file"`
	KeyFile       string   `json:"key_file,omitempty"     yaml:"key_file"`
}

// Config holds the top-level multi-cluster configuration.
type Config struct {
	DefaultCluster string                      `json:"default_cluster" yaml:"default_cluster"`
	Clusters       map[string]ClusterConfig    `json:"clusters"        yaml:"clusters"`
	Auth           serverauth.Config           `json:"auth"            yaml:"auth"`
}

// LoadFromFile reads config from a JSON or YAML file.
func LoadFromFile(path string) (*Config, error) {
	absPath, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve config path: %w", err)
	}
	data, err := os.ReadFile(absPath)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	var cfg Config
	ext := strings.ToLower(filepath.Ext(absPath))
	switch ext {
	case ".yaml", ".yml":
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("parse yaml config: %w", err)
		}
	case ".json":
		if err := json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("parse json config: %w", err)
		}
	default:
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			if err2 := json.Unmarshal(data, &cfg); err2 != nil {
				return nil, fmt.Errorf("parse config: yaml=%v, json=%v", err, err2)
			}
		}
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// LoadFromEnv builds a single-cluster config from environment variables.
func LoadFromEnv() *Config {
	cc := ClusterConfig{
		Brokers:      strings.Split(getEnv("KAFKA_BROKERS", "localhost:9092"), ","),
		KafkaVersion: getEnv("KAFKA_VERSION", "2.7"),
		AuthType:     AuthType(getEnv("KAFKA_AUTH_TYPE", "none")),
		APIKey:       os.Getenv("KAFKA_API_KEY"),
		APISecret:    os.Getenv("KAFKA_API_SECRET"),
		BearerToken:  os.Getenv("KAFKA_BEARER_TOKEN"),
		TLSEnabled:   os.Getenv("KAFKA_TLS_ENABLED") == "true",
		CACertFile:   os.Getenv("KAFKA_CA_CERT_FILE"),
		CertFile:     os.Getenv("KAFKA_CERT_FILE"),
		KeyFile:      os.Getenv("KAFKA_KEY_FILE"),
	}
	name := getEnv("KAFKA_CLUSTER_NAME", "default")
	return &Config{
		DefaultCluster: name,
		Clusters:       map[string]ClusterConfig{name: cc},
	}
}

// Validate checks the config is usable.
func (c *Config) Validate() error {
	if len(c.Clusters) == 0 {
		return fmt.Errorf("no clusters defined in config")
	}
	if c.DefaultCluster != "" {
		if _, ok := c.Clusters[c.DefaultCluster]; !ok {
			return fmt.Errorf("default_cluster %q not found in clusters", c.DefaultCluster)
		}
	}
	return nil
}

// ClusterNames returns all configured cluster names.
func (c *Config) ClusterNames() []string {
	names := make([]string, 0, len(c.Clusters))
	for name := range c.Clusters {
		names = append(names, name)
	}
	return names
}

// ParseKafkaVersion maps version string to sarama.KafkaVersion.
func ParseKafkaVersion(version string) (sarama.KafkaVersion, error) {
	switch version {
	case "2.2", "2.2.0":
		return sarama.V2_2_0_0, nil
	case "2.4", "2.4.0":
		return sarama.V2_4_0_0, nil
	case "2.7", "2.7.0":
		return sarama.V2_7_0_0, nil
	default:
		v, err := sarama.ParseKafkaVersion(version)
		if err != nil {
			return sarama.KafkaVersion{}, fmt.Errorf("unsupported kafka version %q: %w", version, err)
		}
		return v, nil
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
