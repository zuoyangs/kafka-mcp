package kafka

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"sync"

	"github.com/IBM/sarama"
	"kafka-mcp-server/config"
)

// NewSaramaConfig builds a sarama.Config from a ClusterConfig.
func NewSaramaConfig(cfg *config.ClusterConfig) (*sarama.Config, error) {
	sc := sarama.NewConfig()

	ver, err := config.ParseKafkaVersion(cfg.KafkaVersion)
	if err != nil {
		return nil, err
	}
	sc.Version = ver

	sc.Producer.Return.Successes = true
	sc.Producer.Return.Errors = true
	sc.Consumer.Return.Errors = true
	sc.Consumer.Offsets.Initial = sarama.OffsetNewest

	switch cfg.AuthType {
	case config.AuthNone:
	case config.AuthAPIKey:
		if cfg.APIKey == "" || cfg.APISecret == "" {
			return nil, fmt.Errorf("api_key and api_secret required for apikey auth")
		}
		sc.Net.SASL.Enable = true
		sc.Net.SASL.Mechanism = sarama.SASLTypePlaintext
		sc.Net.SASL.User = cfg.APIKey
		sc.Net.SASL.Password = cfg.APISecret
	case config.AuthBearer:
		if cfg.BearerToken == "" {
			return nil, fmt.Errorf("bearer_token required for bearer auth")
		}
		sc.Net.SASL.Enable = true
		sc.Net.SASL.Mechanism = sarama.SASLTypeOAuth
		sc.Net.SASL.TokenProvider = &staticTokenProvider{token: cfg.BearerToken}
	case config.AuthSCRAM:
		if cfg.SASLUsername == "" || cfg.SASLPassword == "" {
			return nil, fmt.Errorf("sasl_username and sasl_password required for scram auth")
		}
		sc.Net.SASL.Enable = true
		sc.Net.SASL.User = cfg.SASLUsername
		sc.Net.SASL.Password = cfg.SASLPassword
		mechanism := cfg.SASLMechanism
		if mechanism == "" {
			mechanism = "SCRAM-SHA-512"
		}
		switch mechanism {
		case "SCRAM-SHA-256":
			sc.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
			sc.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA256} }
		case "SCRAM-SHA-512":
			sc.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
			sc.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient { return &XDGSCRAMClient{HashGeneratorFcn: SHA512} }
		default:
			return nil, fmt.Errorf("unsupported SCRAM mechanism: %s", mechanism)
		}
	default:
		return nil, fmt.Errorf("unknown auth type: %s", cfg.AuthType)
	}

	if cfg.TLSEnabled {
		tlsCfg, err := buildTLSConfig(cfg)
		if err != nil {
			return nil, fmt.Errorf("tls config: %w", err)
		}
		sc.Net.TLS.Enable = true
		sc.Net.TLS.Config = tlsCfg
	}

	return sc, nil
}

type staticTokenProvider struct {
	token string
}

func (s *staticTokenProvider) Token() (*sarama.AccessToken, error) {
	return &sarama.AccessToken{Token: s.token}, nil
}

func buildTLSConfig(cfg *config.ClusterConfig) (*tls.Config, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}

	if cfg.CACertFile != "" {
		caCert, err := os.ReadFile(cfg.CACertFile)
		if err != nil {
			return nil, fmt.Errorf("read CA cert: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("failed to parse CA cert")
		}
		tlsCfg.RootCAs = pool
	}

	if cfg.CertFile != "" && cfg.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load client cert: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}

// Client wraps sarama operations for a single cluster.
type Client struct {
	Name   string
	cfg    *config.ClusterConfig
	sarCfg *sarama.Config
}

// NewClient creates a Client for a single cluster.
func NewClient(name string, cfg *config.ClusterConfig) (*Client, error) {
	sc, err := NewSaramaConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &Client{Name: name, cfg: cfg, sarCfg: sc}, nil
}

// ClientManager manages multiple named Kafka clients.
type ClientManager struct {
	mu             sync.RWMutex
	clients        map[string]*Client
	defaultCluster string
}

// NewClientManager initializes clients for all clusters in the config.
func NewClientManager(cfg *config.Config) (*ClientManager, error) {
	mgr := &ClientManager{
		clients:        make(map[string]*Client),
		defaultCluster: cfg.DefaultCluster,
	}

	for name, cc := range cfg.Clusters {
		cc := cc
		client, err := NewClient(name, &cc)
		if err != nil {
			return nil, fmt.Errorf("init cluster %q: %w", name, err)
		}
		mgr.clients[name] = client
	}

	return mgr, nil
}

// GetClient returns the client for the given cluster name.
// If clusterName is empty, returns the default cluster client.
func (m *ClientManager) GetClient(clusterName string) (*Client, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if clusterName == "" {
		clusterName = m.defaultCluster
	}
	c, ok := m.clients[clusterName]
	if !ok {
		return nil, fmt.Errorf("cluster %q not found, available: %v", clusterName, m.ClusterNames())
	}
	return c, nil
}

// ClusterNames returns all available cluster names.
func (m *ClientManager) ClusterNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.clients))
	for name := range m.clients {
		names = append(names, name)
	}
	return names
}

// DefaultCluster returns the default cluster name.
func (m *ClientManager) DefaultCluster() string {
	return m.defaultCluster
}

// ClusterInfo returns summary info for a cluster.
type ClusterInfo struct {
	Name         string   `json:"name"`
	Brokers      []string `json:"brokers"`
	KafkaVersion string   `json:"kafka_version"`
	AuthType     string   `json:"auth_type"`
	IsDefault    bool     `json:"is_default"`
}

// ListClusters returns info about all configured clusters.
func (m *ClientManager) ListClusters() []ClusterInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var result []ClusterInfo
	for name, c := range m.clients {
		result = append(result, ClusterInfo{
			Name:         name,
			Brokers:      c.cfg.Brokers,
			KafkaVersion: c.cfg.KafkaVersion,
			AuthType:     string(c.cfg.AuthType),
			IsDefault:    name == m.defaultCluster,
		})
	}
	return result
}
