// Package config loads models.yaml, the model registry shared by gateway, workers and mock-llm.
package config

import (
	"fmt"
	"os"
	"sort"
	"strings"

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
	// Not implemented yet: real providers also limit TOKENS per second/minute (TPM), not just requests.
	// We could factor that in with e.g. `tokens_per_second`, charging each request
	// (prompt tokens + max_tokens) against a token bucket before dispatch, and refunding unused output tokens.
}

// Queue.MaxBacklog is an OPTIONAL safety valve (priority name -> cap). Leave it unset to admit every
// request and let the per-request deadline decide: Temporal drops tasks whose deadline passes while
// queued, so no inference is wasted on expired requests.
type Queue struct {
	MaxBacklog map[string]int64 `yaml:"max_backlog"`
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

// Mock configures mock-llm: latency = TimePerOutTokenMs x output tokens.
// Output tokens = prompt length in tokens (chars/4), capped by the request max_tokens.
type Mock struct {
	TimePerOutTokenMs float64 `yaml:"time_per_out_token_ms"`
	ErrorRate         float64 `yaml:"error_rate"`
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

// Three priority classes map to Temporal priority keys (1 = highest, 5 = lowest, 3 = Temporal default).
// high/normal/low are accepted as aliases.
var PriorityKeys = map[string]int{"P0": 1, "P1": 3, "P2": 5}

var priorityAliases = map[string]string{
	"p0": "P0", "p1": "P1", "p2": "P2",
	"high": "P0", "normal": "P1", "low": "P2",
}

// ParsePriority returns the canonical class (P0/P1/P2) and its Temporal priority key. Empty -> P1.
func ParsePriority(v string) (string, int, bool) {
	v = strings.ToLower(strings.TrimSpace(v))
	if v == "" {
		v = "p1"
	}
	name, ok := priorityAliases[v]
	if !ok {
		return "", 0, false
	}
	return name, PriorityKeys[name], true
}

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
		if m == nil { // allow `my-model: {}`
			m = &Model{}
			c.Models[name] = m
		}
		m.Name = name
		applyDefaults(m)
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

// applyDefaults lets a mock model be declared with only its name and mock settings.
func applyDefaults(m *Model) {
	if m.Upstream.Type == "" {
		m.Upstream.Type = "openai"
	}
	if m.Upstream.BaseURL == "" {
		m.Upstream.BaseURL = "http://mock-llm:9000/" + m.Upstream.Type
	}
	if m.Upstream.Model == "" {
		m.Upstream.Model = m.Name
	}
	if m.Limits.MaxConcurrency == 0 {
		m.Limits.MaxConcurrency = 10
	}
	if m.Limits.RPM == 0 {
		m.Limits.RPM = 600
	}
	if m.Mock.TimePerOutTokenMs == 0 {
		m.Mock.TimePerOutTokenMs = 10
	}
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
