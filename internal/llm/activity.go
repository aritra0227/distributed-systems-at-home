// Package llm holds the Temporal activity that calls an upstream model, plus provider adapters.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/aritra0227/distributed-systems-at-home/internal/config"
)

// ActivityName is the registered Temporal activity type.
const ActivityName = "ChatCompletion"

// Error types used by the gateway to map failures to HTTP codes.
const (
	ErrUpstreamRateLimited = "UpstreamRateLimited"
	ErrUpstream5xx         = "Upstream5xx"
	ErrUpstreamTimeout     = "UpstreamTimeout"
	ErrUpstreamBadRequest  = "UpstreamBadRequest"
	ErrDeadlineExceeded    = "DeadlineExceeded"
)

type ChatInput struct {
	RequestID      string          `json:"request_id"`
	Model          string          `json:"model"`
	Body           json.RawMessage `json:"body"`             // the client's original OpenAI chat.completions request
	DeadlineUnixMs int64           `json:"deadline_unix_ms"` // absolute client deadline (arrival + X-Timeout-Ms)
}

type ChatOutput struct {
	Response   json.RawMessage `json:"response"` // OpenAI chat.completion object
	QueueMs    int64           `json:"queue_ms"`
	UpstreamMs int64           `json:"upstream_ms"`
	Attempt    int32           `json:"attempt"`
}

var (
	upstreamLatency = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "worker_upstream_latency_seconds",
		Help:    "Latency of upstream model calls.",
		Buckets: []float64{.1, .25, .5, 1, 2, 3, 5, 8, 13, 20, 30},
	}, []string{"model"})
	upstreamRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "worker_upstream_requests_total",
		Help: "Upstream model calls by result code.",
	}, []string{"model", "code"})
	queueWait = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "worker_queue_wait_seconds",
		Help:    "Time a task waited in the Temporal task queue before a worker started it (schedule-to-start).",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30},
	}, []string{"model"})
	cancelledCalls = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "worker_cancelled_calls_total",
		Help: "In-flight upstream calls aborted because the client deadline passed or the activity was cancelled.",
	}, []string{"model"})
	slotsBusy = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "worker_slots_busy",
		Help: "Activity slots currently executing.",
	}, []string{"model"})
	SlotsTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "worker_slots_total",
		Help: "Activity slots configured for this replica.",
	}, []string{"model"})
)

type Activities struct {
	Model *config.Model
	HTTP  *http.Client
}

func (a *Activities) ChatCompletion(ctx context.Context, in ChatInput) (*ChatOutput, error) {
	info := activity.GetInfo(ctx)
	queue := info.StartedTime.Sub(info.ScheduledTime)
	queueWait.WithLabelValues(a.Model.Name).Observe(queue.Seconds())
	slotsBusy.WithLabelValues(a.Model.Name).Inc()
	defer slotsBusy.WithLabelValues(a.Model.Name).Dec()

	// Enforce the client's absolute deadline. The SDK's own context deadline is computed from the
	// current attempt's schedule time, so on retries it could run past what the client asked for.
	// When this context ends, the in-flight HTTP call to the model is aborted.
	if in.DeadlineUnixMs > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.UnixMilli(in.DeadlineUnixMs))
		defer cancel()
	}

	// Heartbeat in the background: a crashed worker is detected within HeartbeatTimeout, and a
	// cancellation requested by the gateway is delivered on the heartbeat response (cancels ctx).
	hbCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	}()

	start := time.Now()
	resp, err := a.call(ctx, in.Body)
	elapsed := time.Since(start)
	upstreamLatency.WithLabelValues(a.Model.Name).Observe(elapsed.Seconds())
	if err != nil {
		if ctx.Err() != nil { // deadline passed or activity cancelled: the upstream call was aborted
			cancelledCalls.WithLabelValues(a.Model.Name).Inc()
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, temporal.NewNonRetryableApplicationError("client deadline exceeded", ErrDeadlineExceeded, ctx.Err())
			}
			return nil, ctx.Err()
		}
		return nil, err
	}
	return &ChatOutput{Response: resp, QueueMs: queue.Milliseconds(), UpstreamMs: elapsed.Milliseconds(), Attempt: info.Attempt}, nil
}

func (a *Activities) call(ctx context.Context, body json.RawMessage) (json.RawMessage, error) {
	up := a.Model.Upstream
	var (
		url     string
		payload []byte
		err     error
		headers = map[string]string{"Content-Type": "application/json"}
	)
	key := os.Getenv(up.APIKeyEnv)
	switch up.Type {
	case "anthropic":
		url = strings.TrimRight(up.BaseURL, "/") + "/v1/messages"
		payload, err = toAnthropic(body, up.Model)
		headers["x-api-key"] = key
		headers["anthropic-version"] = "2023-06-01"
	default: // openai-compatible passthrough, swapping in the upstream model name
		url = strings.TrimRight(up.BaseURL, "/") + "/v1/chat/completions"
		payload, err = withModel(body, up.Model)
		headers["Authorization"] = "Bearer " + key
	}
	if err != nil {
		upstreamRequests.WithLabelValues(a.Model.Name, "400").Inc()
		return nil, temporal.NewNonRetryableApplicationError("invalid request: "+err.Error(), ErrUpstreamBadRequest, err)
	}

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := a.HTTP.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			upstreamRequests.WithLabelValues(a.Model.Name, "cancelled").Inc()
			return nil, ctx.Err()
		}
		upstreamRequests.WithLabelValues(a.Model.Name, "timeout").Inc()
		return nil, temporal.NewApplicationError("upstream unreachable or timed out: "+err.Error(), ErrUpstreamTimeout)
	}
	defer res.Body.Close()
	data, _ := io.ReadAll(res.Body)
	upstreamRequests.WithLabelValues(a.Model.Name, strconv.Itoa(res.StatusCode)).Inc()

	switch {
	case res.StatusCode == http.StatusTooManyRequests:
		delay := time.Second
		if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil {
			delay = time.Duration(s) * time.Second
		}
		return nil, temporal.NewApplicationErrorWithOptions("upstream rate limited", ErrUpstreamRateLimited,
			temporal.ApplicationErrorOptions{NextRetryDelay: delay})
	case res.StatusCode >= 500:
		return nil, temporal.NewApplicationError(fmt.Sprintf("upstream %d: %s", res.StatusCode, truncate(data)), ErrUpstream5xx)
	case res.StatusCode >= 400:
		return nil, temporal.NewNonRetryableApplicationError(fmt.Sprintf("upstream %d: %s", res.StatusCode, truncate(data)), ErrUpstreamBadRequest, nil)
	}

	if up.Type == "anthropic" {
		return fromAnthropic(data)
	}
	return data, nil
}

func truncate(b []byte) string {
	if len(b) > 300 {
		b = b[:300]
	}
	return string(b)
}

// ---- adapters ----

func withModel(body json.RawMessage, model string) ([]byte, error) {
	var m map[string]any
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, err
	}
	m["model"] = model
	return json.Marshal(m)
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

func toAnthropic(body json.RawMessage, model string) ([]byte, error) {
	var in struct {
		Messages    []chatMessage `json:"messages"`
		MaxTokens   int           `json:"max_tokens"`
		Temperature *float64      `json:"temperature,omitempty"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, err
	}
	if len(in.Messages) == 0 {
		return nil, errors.New("messages is required")
	}
	out := map[string]any{"model": model, "max_tokens": 1024}
	if in.MaxTokens > 0 {
		out["max_tokens"] = in.MaxTokens
	}
	if in.Temperature != nil {
		out["temperature"] = *in.Temperature
	}
	var system []string
	msgs := []chatMessage{}
	for _, m := range in.Messages {
		if m.Role == "system" {
			system = append(system, m.Content)
			continue
		}
		msgs = append(msgs, m)
	}
	if len(system) > 0 {
		out["system"] = strings.Join(system, "\n")
	}
	out["messages"] = msgs
	return json.Marshal(out)
}

func fromAnthropic(data []byte) (json.RawMessage, error) {
	var r struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		StopReason string `json:"stop_reason"`
		Usage      struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return nil, temporal.NewNonRetryableApplicationError("bad upstream response", ErrUpstreamBadRequest, err)
	}
	var text strings.Builder
	for _, c := range r.Content {
		if c.Type == "text" {
			text.WriteString(c.Text)
		}
	}
	finish := "stop"
	if r.StopReason == "max_tokens" {
		finish = "length"
	}
	return json.Marshal(map[string]any{
		"id": r.ID, "object": "chat.completion", "created": time.Now().Unix(), "model": r.Model,
		"choices": []any{map[string]any{
			"index": 0, "message": map[string]any{"role": "assistant", "content": text.String()}, "finish_reason": finish,
		}},
		"usage": map[string]any{
			"prompt_tokens": r.Usage.InputTokens, "completion_tokens": r.Usage.OutputTokens,
			"total_tokens": r.Usage.InputTokens + r.Usage.OutputTokens,
		},
	})
}
