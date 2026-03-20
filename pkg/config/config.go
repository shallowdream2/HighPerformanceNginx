package config

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// Config holds the complete proxy configuration.
type Config struct {
	Listen   string          `json:"listen"`
	Backends []BackendConfig `json:"backends"`
	Worker   WorkerConfig    `json:"worker"`
	ConnPool ConnPoolConfig  `json:"conn_pool"`
	Health   HealthConfig    `json:"health"`
	Timeout  TimeoutConfig   `json:"timeout"`
	Log      LogConfig       `json:"log"`
}

// BackendConfig defines a single backend server.
type BackendConfig struct {
	Addr   string `json:"addr"`
	Weight int    `json:"weight"`
}

// WorkerConfig controls the worker pool (sub-reactors).
type WorkerConfig struct {
	// Number of worker goroutines (sub-reactors) for handling established connections.
	// Defaults to runtime.NumCPU() if set to 0.
	Count int `json:"count"`
}

// ConnPoolConfig controls backend connection pooling.
type ConnPoolConfig struct {
	// MaxIdlePerBackend is the max idle connections kept per backend.
	MaxIdlePerBackend int `json:"max_idle_per_backend"`
	// MaxOpenPerBackend is the max total connections per backend.
	MaxOpenPerBackend int `json:"max_open_per_backend"`
	// IdleTimeout is how long an idle connection stays in the pool.
	IdleTimeout Duration `json:"idle_timeout"`
}

// HealthConfig controls backend health checking.
type HealthConfig struct {
	Interval Duration `json:"interval"`
	Timeout  Duration `json:"timeout"`
}

// TimeoutConfig controls various timeouts.
type TimeoutConfig struct {
	Connect Duration `json:"connect"`
	Read    Duration `json:"read"`
	Write   Duration `json:"write"`
}

// LogConfig controls logging.
type LogConfig struct {
	Level string `json:"level"` // debug, info, warn, error
}

// Duration wraps time.Duration for JSON marshal/unmarshal.
type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	dur, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	d.Duration = dur
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.Duration.String())
}

// DefaultConfig returns a config with sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		Listen: ":8080",
		Backends: []BackendConfig{
			{Addr: "127.0.0.1:9090", Weight: 1},
		},
		Worker: WorkerConfig{Count: 0},
		ConnPool: ConnPoolConfig{
			MaxIdlePerBackend: 32,
			MaxOpenPerBackend: 128,
			IdleTimeout:       Duration{90 * time.Second},
		},
		Health: HealthConfig{
			Interval: Duration{5 * time.Second},
			Timeout:  Duration{2 * time.Second},
		},
		Timeout: TimeoutConfig{
			Connect: Duration{3 * time.Second},
			Read:    Duration{30 * time.Second},
			Write:   Duration{30 * time.Second},
		},
		Log: LogConfig{Level: "info"},
	}
}

// Load reads a config file from disk. Falls back to defaults for missing fields.
func Load(path string) (*Config, error) {
	cfg := DefaultConfig()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validate config: %w", err)
	}
	return cfg, nil
}

// Validate checks config integrity.
func (c *Config) Validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen address is required")
	}
	if len(c.Backends) == 0 {
		return fmt.Errorf("at least one backend is required")
	}
	for i, b := range c.Backends {
		if b.Addr == "" {
			return fmt.Errorf("backend[%d]: addr is required", i)
		}
		if b.Weight < 0 {
			return fmt.Errorf("backend[%d]: weight must be >= 0", i)
		}
	}
	return nil
}
