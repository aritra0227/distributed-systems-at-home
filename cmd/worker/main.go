// Worker: one process serves exactly one model (MODEL env). It polls the model's Temporal
// task queue with a fixed number of slots, which is how per-model concurrency is enforced.
package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"

	"github.com/aritra0227/distributed-systems-at-home/internal/config"
	"github.com/aritra0227/distributed-systems-at-home/internal/llm"
	"github.com/aritra0227/distributed-systems-at-home/internal/tclient"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.MustLoad()
	name := os.Getenv("MODEL")
	m, ok := cfg.Models[name]
	if !ok {
		log.Error("unknown MODEL", "model", name)
		os.Exit(1)
	}

	c := tclient.MustDial(log)
	defer c.Close()

	slots := m.SlotsPerReplica()
	llm.SlotsTotal.WithLabelValues(name).Set(float64(slots))

	w := worker.New(c, config.TaskQueue(name), worker.Options{
		MaxConcurrentActivityExecutionSize: slots,                    // per-replica share of max_concurrency
		TaskQueueActivitiesPerSecond:       m.ActivitiesPerSecond(), // global rpm limit, enforced server-side
		WorkerStopTimeout:                  60 * time.Second,         // drain in-flight calls on SIGTERM
	})
	acts := &llm.Activities{Model: m, HTTP: &http.Client{Timeout: time.Duration(m.Timeouts.AttemptMs) * time.Millisecond}}
	w.RegisterActivityWithOptions(acts.ChatCompletion, activity.RegisterOptions{Name: llm.ActivityName})

	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		_ = http.ListenAndServe(":9100", mux)
	}()

	log.Info("worker starting", "model", name, "task_queue", config.TaskQueue(name), "slots", slots, "rate_per_sec", m.ActivitiesPerSecond())
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Error("worker stopped", "err", err)
		os.Exit(1)
	}
}
