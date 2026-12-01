// Package config loads models.yaml, the model registry shared by gateway, workers and mock-llm.
package config

import (
	"fmt"
	"os"
	"sort"

	"gopkg.in/yaml.v3"
)

type Upstream struct {
	Type      string `yaml:"type"` // "openai" | "anthropic"
	BaseURL   string `yaml:"base_url"`
	Model     string `yaml:"model"`
	APIKeyEnv string `yaml:"api_key_env"`
}

type Limits struct {
	MaxConcurrency int `yaml:"max_concurrency"`
	RPM            int `yaml:"rpm"`
}

type Queue struct {
	MaxBacklog map[string]int64 `yaml:"max_backlog"` // priority name -> cap
}

type Timeouts struct {
	AttemptMs int `yaml:"attempt_ms"`
}

type Retry struct {
	MaxAttempts int32 `yaml:"max_attempts"`
}

type Workers struct {
	Replicas int `yaml:"replicas"`
}

// Mock configures mock-llm: latency = MsPerChar x total characters of message content.
type Mock struct {
	MsPerChar float64 `yaml:"ms_per_char"`
	ErrorRate float64 `yaml:"error_rate"`
}

type Model struct {
	Name     string   `yaml:"-"`
	Upstream Upstream `yaml:"upstream"`
	Limits   Limits   `yaml:"limits"`
	Queue    Queue    `yaml:"queue"`
	Timeouts Timeouts `yaml:"timeouts"`
	Retry    Retry    `yaml:"retry"`
	Workers  Workers  `yaml:"workers"`
	Mock     Mock     `yaml:"mock"`
}

type Config struct {
	Models map[string]*Model `yaml:"models"`
}

// Priority names map to Temporal priority keys (1 = highest, 5 = lowest, 3 = Temporal default).
var PriorityKeys = map[string]int{"high": 1, "normal": 3, "low": 5}

func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := yaml.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	for name, m := range c.Models {
		m.Name = name
		if m.Workers.Replicas < 1 {
			m.Workers.Replicas = 1
		}
		if m.Timeouts.AttemptMs <= 0 {
			m.Timeouts.AttemptMs = 30000
		}
		if m.Retry.MaxAttempts <= 0 {
			m.Retry.MaxAttempts = 3
		}
		if m.Limits.MaxConcurrency < m.Workers.Replicas {
			return nil, fmt.Errorf("model %s: max_concurrency %d < replicas %d", name, m.Limits.MaxConcurrency, m.Workers.Replicas)
		}
	}
	return &c, nil
}

func MustLoad() *Config {
	path := os.Getenv("MODELS_CONFIG")
	if path == "" {
		path = "models.yaml"
	}
	c, err := Load(path)
	if err != nil {
		panic(fmt.Sprintf("load %s: %v", path, err))
	}
	return c
}

// Names returns model names in stable order.
func (c *Config) Names() []string {
	out := make([]string, 0, len(c.Models))
	for n := range c.Models {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// TaskQueue is the Temporal task queue for a model.
func TaskQueue(model string) string { return "model-" + model }

// SlotsPerReplica splits the model's global concurrency limit evenly across worker replicas.
func (m *Model) SlotsPerReplica() int { return m.Limits.MaxConcurrency / m.Workers.Replicas }

// ActivitiesPerSecond is the task-queue-wide rate limit enforced by the Temporal server.
func (m *Model) ActivitiesPerSecond() float64 { return float64(m.Limits.RPM) / 60.0 }
