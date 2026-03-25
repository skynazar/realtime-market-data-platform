package config

import (
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config holds all application configuration.
type Config struct {
	Sources    []SourceConfig `yaml:"sources"`
	Kafka      KafkaConfig    `yaml:"kafka"`
	Redis      RedisConfig    `yaml:"redis"`
	Gateway    GatewayConfig  `yaml:"gateway"`
	GRPC       GRPCConfig     `yaml:"grpc"`
	Monitoring MonitorConfig  `yaml:"monitoring"`
}

// SourceConfig defines a market data source connection.
type SourceConfig struct {
	Name       string        `yaml:"name"`
	Type       string        `yaml:"type"` // "websocket" or "rest"
	URL        string        `yaml:"url"`
	AssetClass string        `yaml:"asset_class"` // "crypto" or "stock"
	APIKey     string        `yaml:"api_key"`
	APISecret  string        `yaml:"api_secret"`
	Symbols    []string      `yaml:"symbols"`
	Reconnect  ReconnectConfig `yaml:"reconnect"`
}

// ReconnectConfig controls reconnection behavior per source.
type ReconnectConfig struct {
	InitialDelay time.Duration `yaml:"initial_delay"`
	MaxDelay     time.Duration `yaml:"max_delay"`
	MaxRetries   int           `yaml:"max_retries"` // 0 = unlimited
}

// KafkaConfig holds Kafka/Redpanda connection settings.
type KafkaConfig struct {
	Brokers       []string `yaml:"brokers"`
	TopicPrefix   string   `yaml:"topic_prefix"`
	ConsumerGroup string   `yaml:"consumer_group"`
	Partitions    int      `yaml:"partitions"`
	Replication   int      `yaml:"replication"`
}

// RedisConfig holds Redis cluster settings.
type RedisConfig struct {
	Addrs    []string `yaml:"addrs"`
	Password string   `yaml:"password"`
	DB       int      `yaml:"db"`
}

// GatewayConfig controls the WebSocket gateway behavior.
type GatewayConfig struct {
	Addr               string        `yaml:"addr"`
	MaxConnsPerClient  int           `yaml:"max_conns_per_client"`
	MaxSubsPerConn     int           `yaml:"max_subs_per_conn"`
	HeartbeatInterval  time.Duration `yaml:"heartbeat_interval"`
	HeartbeatTimeout   time.Duration `yaml:"heartbeat_timeout"`
	ClientThrottleRate int           `yaml:"client_throttle_rate"` // max updates/sec per symbol
	WriteBufferSize    int           `yaml:"write_buffer_size"`
	ReadBufferSize     int           `yaml:"read_buffer_size"`
}

// GRPCConfig holds gRPC server settings.
type GRPCConfig struct {
	Addr string `yaml:"addr"`
}

// MonitorConfig holds observability settings.
type MonitorConfig struct {
	MetricsAddr     string        `yaml:"metrics_addr"`
	StaleThreshold  time.Duration `yaml:"stale_threshold"`
	HealthCheckPort int           `yaml:"health_check_port"`
}

// Load reads configuration from a YAML file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}
