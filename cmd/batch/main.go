// Batch service: OpenAI-style Files + Batches API, backed by SQLite and a blob directory.
// Each batch is a Temporal workflow (BatchWorkflow) whose long-running Dispatch activity submits
// every item as a Standalone Activity on the SAME per-model task queues and workers as sync traffic,
// at the lowest priority (key 5), with unlimited retries and no deadline. It only enqueues while the
// model's queue has no synchronous backlog, so batch work fills spare capacity only.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	_ "modernc.org/sqlite"

	"github.com/aritra0227/distributed-systems-at-home/internal/config"
	"github.com/aritra0227/distributed-systems-at-home/internal/llm"
	"github.com/aritra0227/distributed-systems-at-home/internal/tclient"
)

const batchTaskQueue = "batch"

var (
	dispatched = promauto.NewCounterVec(prometheus.CounterOpts{Name: "batch_dispatched_total", Help: "Batch items submitted to model task queues."}, []string{"model"})
	finished   = promauto.NewCounterVec(prometheus.CounterOpts{Name: "batch_items_finished_total", Help: "Batch items finished by status."}, []string{"model", "status"})
	paused     = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "batch_paused", Help: "1 while batch dispatch to a model is paused because synchronous requests are queued."}, []string{"model"})
	inflightG  = promauto.NewGaugeVec(prometheus.GaugeOpts{Name: "batch_inflight", Help: "Batch items submitted and not yet finished."}, []string{"model"})
)

type server struct {
	db      *sql.DB
	tc      client.Client
	cfg     *config.Config
	blobDir string
	log     *slog.Logger
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	cfg := config.MustLoad()
	dataDir := os.Getenv("DATA_DIR")
	if dataDir == "" {
		dataDir = "/data"
	}
	blobDir := filepath.Join(dataDir, "blobs")
	_ = os.MkdirAll(blobDir, 0o755)

	db, err := sql.Open("sqlite", filepath.Join(dataDir, "batch.db")+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil {
		panic(err)
	}
	db.SetMaxOpenConns(1) // SQLite: single writer
	for _, q := range []string{
		`CREATE TABLE IF NOT EXISTS files(id TEXT PRIMARY KEY, path TEXT NOT NULL, bytes INTEGER, created_at INTEGER)`,
		`CREATE TABLE IF NOT EXISTS batches(id TEXT PRIMARY KEY, owner TEXT, input_path TEXT, status TEXT, output_file_id TEXT, created_at INTEGER, completed_at INTEGER)`,
		`CREATE TABLE IF NOT EXISTS items(batch_id TEXT, idx INTEGER, custom_id TEXT, model TEXT, body TEXT, status TEXT, response TEXT, error TEXT, PRIMARY KEY(batch_id, idx))`,
		`CREATE INDEX IF NOT EXISTS items_status ON items(batch_id, status)`,
	} {
		if _, err := db.Exec(q); err != nil {
			panic(err)
		}
	}

	tc := tclient.MustDial(log)
	s := &server{db: db, tc: tc, cfg: cfg, blobDir: blobDir, log: log}

	w := worker.New(tc, batchTaskQueue, worker.Options{})
	w.RegisterWorkflowWithOptions(BatchWorkflow, workflow.RegisterOptions{Name: "BatchWorkflow"})
	w.RegisterActivityWithOptions(s.Ingest, activity.RegisterOptions{Name: "BatchIngest"})
	w.RegisterActivityWithOptions(s.Dispatch, activity.RegisterOptions{Name: "BatchDispatch"})
	w.RegisterActivityWithOptions(s.Finalize, activity.RegisterOptions{Name: "BatchFinalize"})
	go func() {
		if err := w.Run(worker.InterruptCh()); err != nil {
			log.Error("batch worker stopped", "err", err)
			os.Exit(1)
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/files", s.uploadFile)
	mux.HandleFunc("GET /v1/files/{id}/content", s.fileContent)
	mux.HandleFunc("POST /v1/batches", s.createBatch)
	mux.HandleFunc("GET /v1/batches/{id}", s.getBatch)
	mux.HandleFunc("POST /v1/batches/{id}/cancel", s.cancelBatch)
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	log.Info("batch service listening", "addr", ":8081")
	if err := http.ListenAndServe(":8081", mux); err != nil {
		panic(err)
	}
}

// ---------------- Temporal workflow ----------------

// BatchWorkflow: ingest the blob into SQLite -> dispatch all items (until done or cancelled) -> write output blob.
func BatchWorkflow(ctx workflow.Context, batchID string) error {
	forever := &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: time.Minute} // MaximumAttempts 0 = unlimited
	short := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Minute, RetryPolicy: forever})
	if err := workflow.ExecuteActivity(short, "BatchIngest", batchID).Get(short, nil); err != nil {
		return err
	}
	long := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 30 * 24 * time.Hour, HeartbeatTimeout: 5 * time.Second, // SDK heartbeats at 0.8x this, so a cancel lands in ~4s
		WaitForCancellation: true, RetryPolicy: forever, // a crashed dispatcher resumes from SQLite
	})
	err := workflow.ExecuteActivity(long, "BatchDispatch", batchID).Get(long, nil)
	status := "completed"
	if err != nil {
		if !temporal.IsCanceledError(err) && ctx.Err() == nil {
			return err
		}
		status = "cancelled"
	}
	fctx, _ := workflow.NewDisconnectedContext(short) // finalize even after cancellation
	return workflow.ExecuteActivity(fctx, "BatchFinalize", batchID, status).Get(fctx, nil)
}

// Ingest parses the JSONL blob (one OpenAI batch line per request) into SQLite. Idempotent.
func (s *server) Ingest(ctx context.Context, batchID string) error {
	var path string
	if err := s.db.QueryRowContext(ctx, `SELECT input_path FROM batches WHERE id=?`, batchID).Scan(&path); err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return temporal.NewNonRetryableApplicationError("cannot open input blob: "+err.Error(), "BadInput", err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	idx := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var in struct {
			CustomID string          `json:"custom_id"`
			Body     json.RawMessage `json:"body"`
		}
		var hdr struct {
			Model string `json:"model"`
		}
		status, errMsg := "pending", ""
		if err := json.Unmarshal([]byte(line), &in); err != nil || json.Unmarshal(in.Body, &hdr) != nil {
			status, errMsg = "failed", "invalid JSONL line"
		} else if _, ok := s.cfg.Models[hdr.Model]; !ok {
			status, errMsg = "failed", "model "+hdr.Model+" does not exist"
		}
		if _, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO items(batch_id, idx, custom_id, model, body, status, error) VALUES(?,?,?,?,?,?,?)`,
			batchID, idx, in.CustomID, hdr.Model, string(in.Body), status, errMsg); err != nil {
			return err
		}
		idx++
	}
	_, err = s.db.ExecContext(ctx, `UPDATE batches SET status='in_progress' WHERE id=? AND status='validating'`, batchID)
	return err
}

func itemID(batchID string, idx int) string { return fmt.Sprintf("%s-%d", batchID, idx) }

// Dispatch submits pending items as Standalone Activities while the model has spare capacity, and
// records results in SQLite. Backpressure: per model, keep ~2s of batch work queued only while NO
// synchronous request (priority keys 1-4) is waiting; pause entirely while one is.
func (s *server) Dispatch(ctx context.Context, batchID string) error {
	var owner string
	_ = s.db.QueryRowContext(ctx, `SELECT owner FROM batches WHERE id=?`, batchID).Scan(&owner)

	var mu sync.Mutex
	inflight := map[string]int{}
	track := func(model string, idx int, h client.ActivityHandle) {
		mu.Lock()
		inflight[model]++
		inflightG.WithLabelValues(model).Inc()
		mu.Unlock()
		go func() {
			defer func() {
				mu.Lock()
				inflight[model]--
				inflightG.WithLabelValues(model).Dec()
				mu.Unlock()
			}()
			var out llm.ChatOutput
			err := h.Get(ctx, &out)
			if ctx.Err() != nil {
				return // dispatcher stopping; item stays 'submitted' and is re-attached on resume
			}
			if err != nil {
				finished.WithLabelValues(model, "failed").Inc()
				_, _ = s.db.Exec(`UPDATE items SET status='failed', error=? WHERE batch_id=? AND idx=?`, err.Error(), batchID, idx)
				return
			}
			finished.WithLabelValues(model, "completed").Inc()
			_, _ = s.db.Exec(`UPDATE items SET status='completed', response=? WHERE batch_id=? AND idx=?`, string(out.Response), batchID, idx)
		}()
	}

	// Resume after a crash: re-attach to items that were already submitted (no duplicate model calls).
	if rows, err := s.db.QueryContext(ctx, `SELECT idx, model FROM items WHERE batch_id=? AND status='submitted'`, batchID); err == nil {
		type sub struct {
			idx   int
			model string
		}
		var subs []sub
		for rows.Next() {
			var x sub
			_ = rows.Scan(&x.idx, &x.model)
			subs = append(subs, x)
		}
		rows.Close()
		for _, x := range subs {
			track(x.model, x.idx, s.tc.GetActivityHandle(client.GetActivityHandleOptions{ActivityID: itemID(batchID, x.idx)}))
		}
	}

	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			s.cancelOutstanding(batchID)
			return ctx.Err()
		case <-t.C:
		}
		activity.RecordHeartbeat(ctx) // also how a user's cancel reaches this activity

		pending := map[string]int{}
		rows, err := s.db.QueryContext(ctx, `SELECT model, COUNT(*) FROM items WHERE batch_id=? AND status='pending' GROUP BY model`, batchID)
		if err != nil {
			continue
		}
		for rows.Next() {
			var m string
			var n int
			_ = rows.Scan(&m, &n)
			pending[m] = n
		}
		rows.Close()
		mu.Lock()
		totalInflight := 0
		for _, n := range inflight {
			totalInflight += n
		}
		mu.Unlock()
		if len(pending) == 0 && totalInflight == 0 {
			return nil
		}

		for model, n := range pending {
			m := s.cfg.Models[model]
			syncBacklog, batchBacklog := s.backlog(ctx, model)
			target := 0
			if syncBacklog == 0 {
				target = int(math.Ceil(m.ActivitiesPerSecond() * 2)) // ~2s of work for this model
				paused.WithLabelValues(model).Set(0)
			} else {
				paused.WithLabelValues(model).Set(1)
			}
			mu.Lock()
			room := min(target-int(batchBacklog), m.Limits.MaxConcurrency+target-inflight[model], n)
			mu.Unlock()
			if room <= 0 {
				continue
			}
			s.submit(ctx, batchID, owner, model, room, track)
		}
	}
}

func (s *server) submit(ctx context.Context, batchID, owner, model string, n int, track func(string, int, client.ActivityHandle)) {
	m := s.cfg.Models[model]
	rows, err := s.db.QueryContext(ctx, `SELECT idx, body FROM items WHERE batch_id=? AND model=? AND status='pending' ORDER BY idx LIMIT ?`, batchID, model, n)
	if err != nil {
		return
	}
	type it struct {
		idx  int
		body string
	}
	var items []it
	for rows.Next() {
		var x it
		_ = rows.Scan(&x.idx, &x.body)
		items = append(items, x)
	}
	rows.Close()
	for _, x := range items {
		// Mark first: if we crash right after submitting, resume re-attaches instead of resubmitting.
		_, _ = s.db.ExecContext(ctx, `UPDATE items SET status='submitted' WHERE batch_id=? AND idx=?`, batchID, x.idx)
		id := itemID(batchID, x.idx)
		h, err := s.tc.ExecuteActivity(ctx, client.StartActivityOptions{
			ID:                  id,
			TaskQueue:           config.TaskQueue(model),
			StartToCloseTimeout: time.Duration(m.Timeouts.AttemptMs) * time.Millisecond, // per attempt; NO overall deadline
			HeartbeatTimeout:    3 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{ // unlimited retries; only bad requests fail
				InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
				NonRetryableErrorTypes: []string{llm.ErrUpstreamBadRequest},
			},
			Priority:                 temporal.Priority{PriorityKey: config.BatchPriorityKey, FairnessKey: "batch-" + owner},
			ActivityIDConflictPolicy: enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING,
			ActivityIDReusePolicy:    enumspb.ACTIVITY_ID_REUSE_POLICY_REJECT_DUPLICATE,
			Summary:                  "batch " + batchID,
		}, llm.ActivityName, llm.ChatInput{RequestID: id, Model: model, Body: json.RawMessage(x.body)})
		if err != nil {
			h = s.tc.GetActivityHandle(client.GetActivityHandleOptions{ActivityID: id})
		}
		dispatched.WithLabelValues(model).Inc()
		track(model, x.idx, h)
	}
}

// backlog returns (synchronous backlog = priority keys 1-4, batch backlog = key 5) for a model's queue.
func (s *server) backlog(ctx context.Context, model string) (int64, int64) {
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	resp, err := s.tc.WorkflowService().DescribeTaskQueue(cctx, &workflowservice.DescribeTaskQueueRequest{
		Namespace: "default", TaskQueue: &taskqueuepb.TaskQueue{Name: config.TaskQueue(model), Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
		TaskQueueType: enumspb.TASK_QUEUE_TYPE_ACTIVITY, ReportStats: true,
	})
	if err != nil {
		return 1, 0 // unknown -> be conservative, don't add batch work
	}
	var syncB, batchB int64
	for k, st := range resp.GetStatsByPriorityKey() {
		if int(k) >= config.BatchPriorityKey {
			batchB += st.GetApproximateBacklogCount()
		} else {
			syncB += st.GetApproximateBacklogCount()
		}
	}
	return syncB, batchB
}

func (s *server) cancelOutstanding(batchID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rows, err := s.db.QueryContext(ctx, `SELECT idx FROM items WHERE batch_id=? AND status='submitted'`, batchID)
	if err == nil {
		var ids []int
		for rows.Next() {
			var i int
			_ = rows.Scan(&i)
			ids = append(ids, i)
		}
		rows.Close()
		for _, i := range ids {
			_ = s.tc.GetActivityHandle(client.GetActivityHandleOptions{ActivityID: itemID(batchID, i)}).
				Cancel(ctx, client.CancelActivityOptions{Reason: "batch cancelled by user"})
		}
	}
	_, _ = s.db.ExecContext(ctx, `UPDATE items SET status='cancelled' WHERE batch_id=? AND status IN ('pending','submitted')`, batchID)
}

// Finalize writes the output JSONL blob (OpenAI batch output format) and closes the batch.
func (s *server) Finalize(ctx context.Context, batchID, status string) error {
	rows, err := s.db.QueryContext(ctx, `SELECT idx, custom_id, status, COALESCE(response,''), COALESCE(error,'') FROM items WHERE batch_id=? ORDER BY idx`, batchID)
	if err != nil {
		return err
	}
	fileID := "file-out-" + batchID
	path := filepath.Join(s.blobDir, fileID+".jsonl")
	f, err := os.Create(path)
	if err != nil {
		rows.Close()
		return err
	}
	enc := json.NewEncoder(f)
	for rows.Next() {
		var idx int
		var customID, st, resp, errMsg string
		_ = rows.Scan(&idx, &customID, &st, &resp, &errMsg)
		line := map[string]any{"id": itemID(batchID, idx), "custom_id": customID, "response": nil, "error": nil}
		if st == "completed" {
			line["response"] = map[string]any{"status_code": 200, "request_id": itemID(batchID, idx), "body": json.RawMessage(resp)}
		} else {
			line["error"] = map[string]any{"code": st, "message": errMsg}
		}
		_ = enc.Encode(line)
	}
	rows.Close()
	_ = f.Close()
	fi, _ := os.Stat(path)
	_, _ = s.db.ExecContext(ctx, `INSERT OR REPLACE INTO files(id, path, bytes, created_at) VALUES(?,?,?,?)`, fileID, path, fi.Size(), time.Now().Unix())
	_, err = s.db.ExecContext(ctx, `UPDATE batches SET status=?, output_file_id=?, completed_at=? WHERE id=?`, status, fileID, time.Now().Unix(), batchID)
	return err
}

// ---------------- HTTP API ----------------

func (s *server) uploadFile(w http.ResponseWriter, r *http.Request) {
	var src io.Reader = r.Body
	name := "upload.jsonl"
	if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/") {
		f, hdr, err := r.FormFile("file")
		if err != nil {
			writeErr(w, http.StatusBadRequest, "multipart field 'file' is required")
			return
		}
		defer f.Close()
		src, name = f, hdr.Filename
	}
	id := "file-" + newID()
	path := filepath.Join(s.blobDir, id+".jsonl")
	out, err := os.Create(path)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	n, err := io.Copy(out, io.LimitReader(src, 200<<20))
	_ = out.Close()
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	_, _ = s.db.Exec(`INSERT INTO files(id, path, bytes, created_at) VALUES(?,?,?,?)`, id, path, n, time.Now().Unix())
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "object": "file", "bytes": n, "filename": name, "purpose": "batch", "blob_path": path})
}

func (s *server) fileContent(w http.ResponseWriter, r *http.Request) {
	var path string
	if err := s.db.QueryRow(`SELECT path FROM files WHERE id=?`, r.PathValue("id")).Scan(&path); err != nil {
		writeErr(w, http.StatusNotFound, "file not found")
		return
	}
	w.Header().Set("Content-Type", "application/jsonl")
	http.ServeFile(w, r, path)
}

func (s *server) createBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		InputFileID   string `json:"input_file_id"`
		InputBlobPath string `json:"input_blob_path"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	path := ""
	switch {
	case req.InputFileID != "":
		if err := s.db.QueryRow(`SELECT path FROM files WHERE id=?`, req.InputFileID).Scan(&path); err != nil {
			writeErr(w, http.StatusNotFound, "input_file_id not found")
			return
		}
	case req.InputBlobPath != "":
		path = filepath.Clean(filepath.Join(s.blobDir, strings.TrimPrefix(req.InputBlobPath, s.blobDir)))
		if !strings.HasPrefix(path, s.blobDir+string(filepath.Separator)) {
			writeErr(w, http.StatusBadRequest, "input_blob_path must be inside the blob store")
			return
		}
		if _, err := os.Stat(path); err != nil {
			writeErr(w, http.StatusNotFound, "input_blob_path not found")
			return
		}
	default:
		writeErr(w, http.StatusBadRequest, "input_file_id or input_blob_path is required")
		return
	}
	id := "batch_" + newID()
	owner := userOf(r)
	if _, err := s.db.Exec(`INSERT INTO batches(id, owner, input_path, status, created_at) VALUES(?,?,?,?,?)`, id, owner, path, "validating", time.Now().Unix()); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if _, err := s.tc.ExecuteWorkflow(r.Context(), client.StartWorkflowOptions{ID: id, TaskQueue: batchTaskQueue}, "BatchWorkflow", id); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "could not start batch: "+err.Error())
		return
	}
	s.writeBatch(w, id)
}

func (s *server) getBatch(w http.ResponseWriter, r *http.Request) { s.writeBatch(w, r.PathValue("id")) }

func (s *server) cancelBatch(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var owner, status string
	if err := s.db.QueryRow(`SELECT owner, status FROM batches WHERE id=?`, id).Scan(&owner, &status); err != nil {
		writeErr(w, http.StatusNotFound, "batch not found")
		return
	}
	if owner != userOf(r) { // only the user who submitted a batch can cancel it
		writeErr(w, http.StatusForbidden, "only the batch owner can cancel it")
		return
	}
	if status == "completed" || status == "cancelled" {
		s.writeBatch(w, id)
		return
	}
	if err := s.tc.CancelWorkflow(r.Context(), id, ""); err != nil {
		writeErr(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	_, _ = s.db.Exec(`UPDATE batches SET status='cancelling' WHERE id=?`, id)
	s.writeBatch(w, id)
}

func (s *server) writeBatch(w http.ResponseWriter, id string) {
	var owner, path, status string
	var out sql.NullString
	var created int64
	var completed sql.NullInt64
	if err := s.db.QueryRow(`SELECT owner, input_path, status, output_file_id, created_at, completed_at FROM batches WHERE id=?`, id).
		Scan(&owner, &path, &status, &out, &created, &completed); err != nil {
		writeErr(w, http.StatusNotFound, "batch not found")
		return
	}
	counts := map[string]int{"pending": 0, "submitted": 0, "completed": 0, "failed": 0, "cancelled": 0}
	total := 0
	if rows, err := s.db.Query(`SELECT status, COUNT(*) FROM items WHERE batch_id=? GROUP BY status`, id); err == nil {
		for rows.Next() {
			var st string
			var n int
			_ = rows.Scan(&st, &n)
			counts[st] = n
			total += n
		}
		rows.Close()
	}
	obj := map[string]any{
		"id": id, "object": "batch", "endpoint": "/v1/chat/completions", "owner": owner, "input_blob_path": path,
		"status": status, "created_at": created,
		"request_counts": map[string]int{"total": total, "completed": counts["completed"], "failed": counts["failed"],
			"pending": counts["pending"], "in_flight": counts["submitted"], "cancelled": counts["cancelled"]},
	}
	if out.Valid {
		obj["output_file_id"] = out.String
	}
	if completed.Valid {
		obj["completed_at"] = completed.Int64
	}
	writeJSON(w, http.StatusOK, obj)
}

func userOf(r *http.Request) string {
	if u := r.Header.Get("X-User-Id"); u != "" {
		return u
	}
	return "anonymous"
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]any{"error": map[string]any{"message": msg}})
}

func newID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var _ = errors.New
