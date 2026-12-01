// Gateway: stateless OpenAI-compatible HTTP API. It never calls models itself. For each request it
// runs admission control, then starts one Temporal Standalone Activity on the model's task queue
// (with priority + deadline) and waits for the result.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"github.com/aritra0227/distributed-systems-at-home/internal/config"
	"github.com/aritra0227/distributed-systems-at-home/internal/llm"
	"github.com/aritra0227/distributed-systems-at-home/internal/tclient"
)

const (
	defaultTimeout = 30 * time.Second
	maxTimeout     = 120 * time.Second
	minTimeout     = 100 * time.Millisecond
)

var (
	requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_requests_total", Help: "Requests by model, priority and HTTP status.",
	}, []string{"model", "priority", "code"})
	requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_request_duration_seconds",
		Help:    "End-to-end request latency at the gateway.",
		Buckets: []float64{.05, .1, .25, .5, 1, 2, 3, 5, 8, 13, 20, 30, 60, 120},
	}, []string{"model", "priority", "code"})
	queueWait = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "gateway_queue_wait_seconds",
		Help:    "Time the request waited in the model's task queue (successful requests).",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60},
	}, []string{"model", "priority"})
	shedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_shed_total", Help: "Requests rejected at admission (backlog over cap).",
	}, []string{"model", "priority"})
	inflight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_inflight", Help: "Requests currently waiting on a result in this gateway pod.",
	}, []string{"model"})
	backlogGauge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_task_queue_backlog", Help: "Approximate task queue backlog per priority key (from DescribeTaskQueue).",
	}, []string{"model", "priority_key"})
	backlogAge = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_task_queue_backlog_age_seconds", Help: "Age of the oldest task in the backlog.",
	}, []string{"model"})
	cancelledTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "gateway_cancelled_total", Help: "Activities the gateway cancelled because the deadline passed or the client disconnected.",
	}, []string{"model"})
	breakerOpen = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "gateway_breaker_open", Help: "1 if this pod's circuit breaker for the model is open.",
	}, []string{"model"})
)

type backlog struct {
	byKey map[int32]int64
	total int64
}

type gateway struct {
	cfg        *config.Config
	tc         client.Client
	log        *slog.Logger
	ready      atomic.Bool
	temporalOK atomic.Bool

	mu       sync.RWMutex
	backlogs map[string]backlog

	breakers map[string]*breaker
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.MustLoad()
	tc := tclient.MustDial(log)
	defer tc.Close()

	g := &gateway{cfg: cfg, tc: tc, log: log, backlogs: map[string]backlog{}, breakers: map[string]*breaker{}}
	for _, n := range cfg.Names() {
		g.breakers[n] = &breaker{}
	}
	g.temporalOK.Store(true)
	g.ready.Store(true)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	go g.pollBacklog(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("GET /v1/models", g.models)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !g.ready.Load() || !g.temporalOK.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info("gateway listening", "addr", srv.Addr, "models", cfg.Names())
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server error", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	// Graceful shutdown: fail readiness, then drain in-flight requests (bounded by max timeout).
	log.Info("shutting down: draining in-flight requests")
	g.ready.Store(false)
	time.Sleep(2 * time.Second)
	sctx, cancel := context.WithTimeout(context.Background(), maxTimeout+5*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
}

func (g *gateway) chat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	reqID := r.Header.Get("X-Request-Id")
	if reqID == "" {
		reqID = newID()
	}
	w.Header().Set("X-Request-Id", reqID)

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_body", "could not read body")
		return
	}
	var req struct {
		Model    string            `json:"model"`
		Stream   bool              `json:"stream"`
		Messages []json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &req); err != nil || len(req.Messages) == 0 {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_body", "body must be JSON with model and non-empty messages")
		return
	}
	if req.Stream {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "stream_unsupported", "stream=true is not supported yet")
		return
	}
	m, ok := g.cfg.Models[req.Model]
	if !ok {
		writeErr(w, http.StatusNotFound, "invalid_request_error", "model_not_found", "model "+req.Model+" does not exist")
		return
	}

	prio, key, ok := config.ParsePriority(r.Header.Get("X-Priority"))
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_priority", "X-Priority must be P0, P1 or P2 (aliases: high, normal, low)")
		return
	}
	timeout := defaultTimeout
	if v := r.Header.Get("X-Timeout-Ms"); v != "" {
		ms, err := strconv.Atoi(v)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid_request_error", "invalid_timeout", "X-Timeout-Ms must be an integer")
			return
		}
		timeout = min(max(time.Duration(ms)*time.Millisecond, minTimeout), maxTimeout)
	}
	// The deadline is absolute and anchored to when the request ARRIVED, so queue wait, retries and
	// gateway overhead all count against the client's timeout.
	deadline := start.Add(timeout)

	// Fairness key: requests of the same priority are interleaved across users (weighted round-robin
	// inside Temporal), so one user's burst cannot monopolise a model.
	user := r.Header.Get("X-User-Id")
	if user == "" {
		user = "anonymous"
	}
	if len(user) > 64 { // Temporal limit for fairness keys
		user = user[:64]
	}

	code := http.StatusOK
	defer func() {
		requestsTotal.WithLabelValues(m.Name, prio, strconv.Itoa(code)).Inc()
		requestDuration.WithLabelValues(m.Name, prio, strconv.Itoa(code)).Observe(time.Since(start).Seconds())
	}()

	// Circuit breaker: fail fast if this model's upstream is failing.
	br := g.breakers[m.Name]
	if !br.allow() {
		code = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "5")
		writeErr(w, code, "server_error", "model_unavailable", "model is failing upstream; circuit breaker open")
		return
	}

	// Admission control: count tasks queued at this priority or higher (they will be served first).
	if limit := m.Queue.MaxBacklog[prio]; limit > 0 {
		if ahead := g.ahead(m.Name, key); ahead >= limit {
			code = http.StatusTooManyRequests
			shedTotal.WithLabelValues(m.Name, prio).Inc()
			w.Header().Set("Retry-After", "1")
			writeErr(w, code, "rate_limit_error", "queue_full", "model queue is full for this priority, retry later")
			return
		}
	}

	remaining := time.Until(deadline)
	if remaining <= 0 {
		code = http.StatusGatewayTimeout
		writeErr(w, code, "server_error", "deadline_exceeded", "request did not complete within X-Timeout-Ms")
		return
	}
	attempt := time.Duration(m.Timeouts.AttemptMs) * time.Millisecond
	opts := client.StartActivityOptions{
		ID:                     "chat-" + newID(),
		TaskQueue:              config.TaskQueue(m.Name),
		ScheduleToCloseTimeout: remaining,               // whole budget: queue wait + all attempts
		StartToCloseTimeout:    min(attempt, remaining), // one upstream call
		HeartbeatTimeout:       3 * time.Second,         // detect crashed workers + deliver cancellation quickly
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        200 * time.Millisecond,
			BackoffCoefficient:     2,
			MaximumInterval:        2 * time.Second,
			MaximumAttempts:        m.Retry.MaxAttempts,
			NonRetryableErrorTypes: []string{llm.ErrUpstreamBadRequest},
		},
		Priority: temporal.Priority{PriorityKey: key, FairnessKey: user},
		Summary:  m.Name + " " + prio + " " + user,
	}
	if idem := r.Header.Get("Idempotency-Key"); idem != "" {
		// A retry with the same key attaches to the existing activity instead of calling the model again.
		opts.ID = "chat-idem-" + idem
		opts.ActivityIDConflictPolicy = enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING
	}

	inflight.WithLabelValues(m.Name).Inc()
	defer inflight.WithLabelValues(m.Name).Dec()

	// Wait no longer than the client's deadline. Temporal normally reports the timeout itself at the
	// same moment; this context is the backstop, and also fires if the client disconnects.
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	defer cancel()
	handle, err := g.tc.ExecuteActivity(ctx, opts, llm.ActivityName, llm.ChatInput{
		RequestID: reqID, Model: m.Name, Body: body, DeadlineUnixMs: deadline.UnixMilli(),
	})
	if err != nil {
		code = http.StatusServiceUnavailable
		if ctx.Err() != nil {
			code = http.StatusGatewayTimeout
		}
		g.log.Error("start activity failed", "request_id", reqID, "model", m.Name, "err", err)
		writeErr(w, code, "server_error", "scheduler_unavailable", "could not schedule request")
		return
	}

	var out llm.ChatOutput
	if err := handle.Get(ctx, &out); err != nil {
		// Our deadline propagates to the Temporal server over gRPC, which can answer "deadline exceeded"
		// a moment BEFORE our own timer fires, so judge expiry by the clock, not only by ctx.Err().
		expired := ctx.Err() != nil || time.Until(deadline) < 50*time.Millisecond
		if expired {
			// Deadline passed or client went away: cancel the activity so a queued task is removed and an
			// in-flight upstream call is aborted (delivered to the worker on its next heartbeat).
			cctx, ccancel := context.WithTimeout(context.Background(), 2*time.Second)
			if cerr := handle.Cancel(cctx, client.CancelActivityOptions{Reason: "deadline exceeded or client disconnected"}); cerr == nil {
				cancelledTotal.WithLabelValues(m.Name).Inc()
			}
			ccancel()
		}
		var errType, msg string
		code, errType, msg = classify(err)
		// When our context ends, the gRPC long-poll fails with a transport error (RST_STREAM CANCEL)
		// rather than a typed timeout, so decide from the context's state instead of the error value.
		switch {
		case r.Context().Err() != nil:
			code, errType, msg = 499, "client_closed", "client closed request"
		case expired:
			code, errType, msg = http.StatusGatewayTimeout, "deadline_exceeded", "request did not complete within X-Timeout-Ms"
		}
		if code == http.StatusBadGateway {
			br.record(false)
		}
		g.log.Warn("request failed", "request_id", reqID, "activity_id", handle.GetID(), "model", m.Name, "priority", prio,
			"code", code, "err", err.Error(), "total_ms", time.Since(start).Milliseconds())
		writeErr(w, code, "server_error", errType, msg)
		return
	}
	br.record(true)
	queueWait.WithLabelValues(m.Name, prio).Observe(float64(out.QueueMs) / 1000)

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Queue-Ms", strconv.FormatInt(out.QueueMs, 10))
	w.Header().Set("X-Upstream-Ms", strconv.FormatInt(out.UpstreamMs, 10))
	w.Header().Set("X-Attempts", strconv.Itoa(int(out.Attempt)))
	_, _ = w.Write(out.Response)
	g.log.Info("request ok", "request_id", reqID, "activity_id", handle.GetID(), "model", m.Name, "priority", prio,
		"queue_ms", out.QueueMs, "upstream_ms", out.UpstreamMs, "attempt", out.Attempt, "total_ms", time.Since(start).Milliseconds())
}

func classify(err error) (int, string, string) {
	var te *temporal.TimeoutError
	var ae *temporal.ApplicationError
	switch {
	case errors.As(err, &te), errors.Is(err, context.DeadlineExceeded),
		errors.As(err, &ae) && ae.Type() == llm.ErrDeadlineExceeded:
		return http.StatusGatewayTimeout, "deadline_exceeded", "request did not complete within X-Timeout-Ms"
	case errors.Is(err, context.Canceled):
		return 499, "client_closed", "client closed request"
	case errors.As(err, &ae) && ae.Type() == llm.ErrUpstreamBadRequest:
		return http.StatusBadRequest, "upstream_bad_request", ae.Error()
	default:
		return http.StatusBadGateway, "upstream_error", "upstream model failed after retries"
	}
}

func (g *gateway) models(w http.ResponseWriter, _ *http.Request) {
	data := []map[string]any{}
	for _, n := range g.cfg.Names() {
		data = append(data, map[string]any{"id": n, "object": "model", "owned_by": g.cfg.Models[n].Upstream.Type})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

// ahead returns the approximate number of queued tasks with priority key <= key (served before us).
func (g *gateway) ahead(model string, key int) int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	b := g.backlogs[model]
	if len(b.byKey) == 0 {
		return b.total
	}
	var n int64
	for k, v := range b.byKey {
		if int(k) <= key {
			n += v
		}
	}
	return n
}

// pollBacklog refreshes per-priority backlog stats for every model's task queue once a second.
func (g *gateway) pollBacklog(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		allOK := true
		for _, name := range g.cfg.Names() {
			cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			resp, err := g.tc.WorkflowService().DescribeTaskQueue(cctx, &workflowservice.DescribeTaskQueueRequest{
				Namespace:     "default",
				TaskQueue:     &taskqueuepb.TaskQueue{Name: config.TaskQueue(name), Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY,
				ReportStats:   true,
			})
			cancel()
			if err != nil {
				allOK = false
				g.log.Warn("describe task queue failed", "model", name, "err", err)
				continue
			}
			b := backlog{byKey: map[int32]int64{}}
			if s := resp.GetStats(); s != nil {
				b.total = s.GetApproximateBacklogCount()
				backlogAge.WithLabelValues(name).Set(s.GetApproximateBacklogAge().AsDuration().Seconds())
			}
			for _, key := range []int{1, 3, 5} {
				backlogGauge.WithLabelValues(name, strconv.Itoa(key)).Set(0)
			}
			for k, s := range resp.GetStatsByPriorityKey() {
				b.byKey[k] = s.GetApproximateBacklogCount()
				backlogGauge.WithLabelValues(name, strconv.Itoa(int(k))).Set(float64(s.GetApproximateBacklogCount()))
			}
			g.mu.Lock()
			g.backlogs[name] = b
			g.mu.Unlock()
			if br := g.breakers[name]; br != nil {
				breakerOpen.WithLabelValues(name).Set(br.openGauge())
			}
		}
		g.temporalOK.Store(allOK)
	}
}

// breaker is a per-pod circuit breaker on upstream failures (not timeouts/queueing).
// Opens when >= 50% of the last 20 outcomes failed (min 10 samples); stays open 10s, then resets.
type breaker struct {
	mu        sync.Mutex
	window    []bool
	openUntil time.Time
}

func (b *breaker) allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return time.Now().After(b.openUntil)
}

func (b *breaker) record(ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.window = append(b.window, ok)
	if len(b.window) > 20 {
		b.window = b.window[1:]
	}
	if len(b.window) < 10 {
		return
	}
	fails := 0
	for _, v := range b.window {
		if !v {
			fails++
		}
	}
	if fails*2 >= len(b.window) {
		b.openUntil = time.Now().Add(10 * time.Second)
		b.window = nil
	}
}

func (b *breaker) openGauge() float64 {
	if b.allow() {
		return 0
	}
	return 1
}

func writeErr(w http.ResponseWriter, status int, typ, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"message": msg, "type": typ, "code": code}})
}

func newID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
