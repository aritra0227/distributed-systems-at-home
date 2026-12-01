// mock-llm: fake model endpoints. No real provider calls are ever made.
//
//   - POST /openai/v1/chat/completions   (OpenAI-compatible models)
//   - POST /anthropic/v1/messages        (Anthropic Messages API shape)
//
// Latency = time_per_out_token_ms x output tokens (per model, from models.yaml), so small models
// answer fast and large models answer slowly. Output tokens = prompt length in tokens (chars/4),
// capped by the request max_tokens.
// Each model's max_concurrency is enforced: requests over the limit get 429, which proves the
// gateway never exceeds a model's rate limit (mock_limit_exceeded_total should stay 0).
// POST /admin/fault {"model": "...", "error_rate": 0.5, "time_per_out_token_ms": 40} changes behavior at runtime.
package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/aritra0227/distributed-systems-at-home/internal/config"
)

var (
	requests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "mock_requests_total", Help: "Mock model requests by status code.",
	}, []string{"model", "code"})
	limitExceeded = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "mock_limit_exceeded_total", Help: "Requests rejected because the model's max_concurrency was exceeded. Should be 0.",
	}, []string{"model"})
	inflightG = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "mock_inflight", Help: "In-flight requests per model.",
	}, []string{"model"})
)

type modelState struct {
	cfg        *config.Model
	inflight   atomic.Int64
	mu         sync.RWMutex
	msPerToken float64
	errorRate  float64
}

func (s *modelState) params() (float64, float64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.msPerToken, s.errorRate
}

type server struct {
	byUpstream map[string]*modelState // keyed by upstream model name
	log        *slog.Logger
}

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type request struct {
	Model     string    `json:"model"`
	Messages  []message `json:"messages"`
	System    string    `json:"system"`
	MaxTokens int       `json:"max_tokens"`
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.MustLoad()
	s := &server{byUpstream: map[string]*modelState{}, log: log}
	for _, m := range cfg.Models {
		s.byUpstream[m.Upstream.Model] = &modelState{cfg: m, msPerToken: m.Mock.TimePerOutTokenMs, errorRate: m.Mock.ErrorRate}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /openai/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) { s.handle(w, r, "openai") })
	mux.HandleFunc("POST /anthropic/v1/messages", func(w http.ResponseWriter, r *http.Request) { s.handle(w, r, "anthropic") })
	mux.HandleFunc("POST /admin/fault", s.fault)
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	log.Info("mock-llm listening", "addr", ":9000")
	if err := http.ListenAndServe(":9000", mux); err != nil {
		log.Error("server error", "err", err)
		os.Exit(1)
	}
}

func (s *server) handle(w http.ResponseWriter, r *http.Request, api string) {
	var req request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":{"message":"invalid json"}}`, http.StatusBadRequest)
		return
	}
	st, ok := s.byUpstream[req.Model]
	if !ok {
		http.Error(w, `{"error":{"message":"unknown model"}}`, http.StatusNotFound)
		return
	}
	name := st.cfg.Name

	// Enforce the model's concurrency limit like a real provider would.
	n := st.inflight.Add(1)
	defer st.inflight.Add(-1)
	inflightG.WithLabelValues(name).Set(float64(n))
	defer func() { inflightG.WithLabelValues(name).Set(float64(st.inflight.Load())) }()
	if n > int64(st.cfg.Limits.MaxConcurrency) {
		limitExceeded.WithLabelValues(name).Inc()
		requests.WithLabelValues(name, "429").Inc()
		w.Header().Set("Retry-After", "1")
		http.Error(w, `{"error":{"message":"rate limit exceeded","type":"rate_limit_error"}}`, http.StatusTooManyRequests)
		return
	}

	chars := len(req.System)
	var last string
	for _, m := range req.Messages {
		chars += len(m.Content)
		if m.Role == "user" {
			last = m.Content
		}
	}
	// The mock "answers" with as many tokens as the prompt, stopping early at max_tokens (like a real model).
	promptTokens := chars/4 + 1
	outTokens := promptTokens
	if req.MaxTokens > 0 && req.MaxTokens < outTokens {
		outTokens = req.MaxTokens
	}
	msPerToken, errorRate := st.params()
	delay := time.Duration(msPerToken * float64(outTokens) * float64(time.Millisecond))

	select {
	case <-time.After(delay):
	case <-r.Context().Done(): // caller gave up (timeout / cancel)
		requests.WithLabelValues(name, "499").Inc()
		return
	}

	if rand.Float64() < errorRate {
		requests.WithLabelValues(name, "500").Inc()
		http.Error(w, `{"error":{"message":"injected upstream failure","type":"server_error"}}`, http.StatusInternalServerError)
		return
	}

	reply := fmt.Sprintf("[%s mock] %d output tokens in %dms. You said: %s", name, outTokens, delay.Milliseconds(), shorten(last))
	completionTokens := outTokens
	id := fmt.Sprintf("mock-%d", rand.Int64())
	w.Header().Set("Content-Type", "application/json")
	requests.WithLabelValues(name, "200").Inc()
	if api == "anthropic" {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": id, "type": "message", "role": "assistant", "model": req.Model,
			"content":     []any{map[string]any{"type": "text", "text": reply}},
			"stop_reason": "end_turn",
			"usage":       map[string]any{"input_tokens": promptTokens, "output_tokens": completionTokens},
		})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id": id, "object": "chat.completion", "created": time.Now().Unix(), "model": req.Model,
		"choices": []any{map[string]any{
			"index": 0, "message": map[string]any{"role": "assistant", "content": reply}, "finish_reason": "stop",
		}},
		"usage": map[string]any{"prompt_tokens": promptTokens, "completion_tokens": completionTokens, "total_tokens": promptTokens + completionTokens},
	})
}

func (s *server) fault(w http.ResponseWriter, r *http.Request) {
	var f struct {
		Model      string   `json:"model"`
		ErrorRate  *float64 `json:"error_rate"`
		MsPerToken *float64 `json:"time_per_out_token_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var st *modelState
	for _, m := range s.byUpstream {
		if m.cfg.Name == f.Model || m.cfg.Upstream.Model == f.Model {
			st = m
		}
	}
	if st == nil {
		http.Error(w, "unknown model", http.StatusNotFound)
		return
	}
	st.mu.Lock()
	if f.ErrorRate != nil {
		st.errorRate = *f.ErrorRate
	}
	if f.MsPerToken != nil {
		st.msPerToken = *f.MsPerToken
	}
	out := map[string]any{"model": st.cfg.Name, "error_rate": st.errorRate, "time_per_out_token_ms": st.msPerToken}
	st.mu.Unlock()
	s.log.Info("fault updated", "model", st.cfg.Name, "error_rate", out["error_rate"], "time_per_out_token_ms", out["time_per_out_token_ms"])
	_ = json.NewEncoder(w).Encode(out)
}

func shorten(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}
