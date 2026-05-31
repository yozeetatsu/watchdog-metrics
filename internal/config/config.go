package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	LogLevel   string          `yaml:"log_level"`
	Storage    StorageConfig   `yaml:"storage"`
	Collectors CollectorConfig `yaml:"collectors"`
	Alerting   AlertingConfig  `yaml:"alerting"`
	Agent      AgentConfig     `yaml:"agent"`
	API        APIConfig       `yaml:"api"`
}

type StorageConfig struct {
	Type           string        `yaml:"type"`
	Path           string        `yaml:"path"`
	RetentionDays  int           `yaml:"retention_days"`
	FlushInterval  time.Duration `yaml:"flush_interval"`
	MaxBatchSize   int           `yaml:"max_batch_size"`
	CompressionLvl int           `yaml:"compression_level"`
}

type CollectorConfig struct {
	Enabled         []string      `yaml:"enabled"`
	Interval        time.Duration `yaml:"interval"`
	Timeout         time.Duration `yaml:"timeout"`
	CPU             CPUConfig     `yaml:"cpu"`
	Memory          MemoryConfig  `yaml:"memory"`
	Disk            DiskConfig    `yaml:"disk"`
	Network         NetworkConfig `yaml:"network"`
	Process         ProcessConfig `yaml:"process"`
	CustomMetrics   []CustomMetric `yaml:"custom_metrics"`
}

type CPUConfig struct {
	PerCore       bool    `yaml:"per_core"`
	ThresholdWarn float64 `yaml:"threshold_warn"`
	ThresholdCrit float64 `yaml:"threshold_crit"`
}

type MemoryConfig struct {
	IncludeSwap   bool    `yaml:"include_swap"`
	ThresholdWarn float64 `yaml:"threshold_warn"`
	ThresholdCrit float64 `yaml:"threshold_crit"`
}

type DiskConfig struct {
	Paths         []string `yaml:"paths"`
	ThresholdWarn float64  `yaml:"threshold_warn"`
	ThresholdCrit float64  `yaml:"threshold_crit"`
}

type NetworkConfig struct {
	Interfaces    []string `yaml:"interfaces"`
	CollectErrors bool     `yaml:"collect_errors"`
}

type ProcessConfig struct {
	Whitelist []string `yaml:"whitelist"`
	Blacklist []string `yaml:"blacklist"`
	TopN      int      `yaml:"top_n"`
}

type CustomMetric struct {
	Name     string            `yaml:"name"`
	Type     string            `yaml:"type"`
	Command  string            `yaml:"command"`
	Interval time.Duration     `yaml:"interval"`
	Labels   map[string]string `yaml:"labels"`
}

type AlertingConfig struct {
	Enabled      bool                `yaml:"enabled"`
	EvalInterval time.Duration       `yaml:"eval_interval"`
	Rules        []AlertRule         `yaml:"rules"`
	Channels     []NotificationChannel `yaml:"channels"`
}

type AlertRule struct {
	Name        string            `yaml:"name"`
	Metric      string            `yaml:"metric"`
	Condition   string            `yaml:"condition"`
	Threshold   float64           `yaml:"threshold"`
	Duration    time.Duration     `yaml:"duration"`
	Severity    string            `yaml:"severity"`
	Labels      map[string]string `yaml:"labels"`
	Annotations map[string]string `yaml:"annotations"`
}

type NotificationChannel struct {
	Type   string                 `yaml:"type"`
	Name   string                 `yaml:"name"`
	Config map[string]interface{} `yaml:"config"`
}

type AgentConfig struct {
	Enabled    bool          `yaml:"enabled"`
	ListenAddr string        `yaml:"listen_addr"`
	TLSCert    string        `yaml:"tls_cert"`
	TLSKey     string        `yaml:"tls_key"`
	AuthToken  string        `yaml:"auth_token"`
	Timeout    time.Duration `yaml:"timeout"`
}

type APIConfig struct {
	ListenAddr     string        `yaml:"listen_addr"`
	TLSCert        string        `yaml:"tls_cert"`
	TLSKey         string        `yaml:"tls_key"`
	CORSOrigins    []string      `yaml:"cors_origins"`
	RateLimit      int           `yaml:"rate_limit"`
	RequestTimeout time.Duration `yaml:"request_timeout"`
	Auth           AuthConfig    `yaml:"auth"`
}

type AuthConfig struct {
	Enabled  bool     `yaml:"enabled"`
	Type     string   `yaml:"type"`
	APIKeys  []string `yaml:"api_keys"`
	JWTSecret string  `yaml:"jwt_secret"`
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}

	cfg.SetDefaults()
	return &cfg, nil
}

func (c *Config) Validate() error {
	if c.Storage.Type == "" {
		return fmt.Errorf("storage type is required")
	}

	if c.Storage.RetentionDays < 1 {
		return fmt.Errorf("retention days must be at least 1")
	}

	if len(c.Collectors.Enabled) == 0 {
		return fmt.Errorf("at least one collector must be enabled")
	}

	if c.API.ListenAddr == "" {
		return fmt.Errorf("API listen address is required")
	}

	return nil
}

func (c *Config) SetDefaults() {
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}

	if c.Storage.FlushInterval == 0 {
		c.Storage.FlushInterval = 10 * time.Second
	}

	if c.Storage.MaxBatchSize == 0 {
		c.Storage.MaxBatchSize = 1000
	}

	if c.Collectors.Interval == 0 {
		c.Collectors.Interval = 15 * time.Second
	}

	if c.Collectors.Timeout == 0 {
		c.Collectors.Timeout = 10 * time.Second
	}

	if c.Alerting.EvalInterval == 0 {
		c.Alerting.EvalInterval = 30 * time.Second
	}

	if c.Agent.Timeout == 0 {
		c.Agent.Timeout = 30 * time.Second
	}

	if c.API.RequestTimeout == 0 {
		c.API.RequestTimeout = 30 * time.Second
	}

	if c.API.RateLimit == 0 {
		c.API.RateLimit = 100
	}
}
