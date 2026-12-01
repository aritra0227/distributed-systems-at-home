# LLM Inference Gateway: Design

One OpenAI-compatible endpoint in front of many models. It serves synchronous `POST /v1/chat/completions` requests, each with its own priority and timeout. Each model has its own rate limits, its own **Temporal task queue** and its own **worker pool**, and all of it comes from config.

Everything runs locally under Docker Compose:

| Piece | Local setup |
|---|---|
| Queues, scheduling, retries, durability | The Temporal dev server (`temporal server start-dev`). It runs the same server code and the same SDK APIs as a production Temporal cluster or Temporal Cloud. |
| Upstream models | A **mock-llm** container with fake model endpoints; no real provider is called. Latency = `time_per_out_token_ms × output tokens` (output = prompt tokens, capped by `max_tokens`): small models have a small per-token time, large models a large one. It enforces each model's concurrency limit. Load tests stay deterministic and free, and we can see right away if the gateway ever goes over a limit. |

---

## 1. API

**`POST /v1/chat/completions`** follows the OpenAI Chat Completions request and response format. It is plain HTTP plus JSON, so any client works.

With curl:

```bash
curl -s http://localhost:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Priority: P0" \
  -H "X-User-Id: alice" \
  -H "X-Timeout-Ms: 5000" \
  -d '{"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}'
```

With the official OpenAI SDK, unchanged except for `base_url`:

```python
client = OpenAI(base_url="http://localhost:8080/v1", api_key="local")
client.chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "hi"}],
    extra_headers={"X-Priority": "P0", "X-Timeout-Ms": "5000", "X-User-Id": "alice"},
)
```

- **Extensions are sent as headers**, so the request body stays spec-compliant:
  - `X-Priority: P0 | P1 | P2` (P0 = most urgent). Default `P1`. `high`/`normal`/`low` are accepted as aliases.
  - `X-User-Id`: the **fairness key**. Within one priority, Temporal interleaves tasks across users (weighted round-robin), so a burst from one user cannot monopolise a model. Default `anonymous`.
  - `X-Timeout-Ms`. Default `30000`, max `120000`.
- **Response headers:** `X-Request-Id`, `X-Queue-Ms`, `X-Upstream-Ms`.
- **Errors** use the OpenAI error shape `{"error": {"message", "type", "code"}}`:

  | Code | Meaning |
  |---|---|
  | `404 model_not_found` | Model is not in the config |
  | `429 queue_full` | Only if the optional `max_backlog` safety cap is configured (off by default) |
  | `503 model_unavailable` | Circuit breaker is open, or Temporal is unreachable |
  | `504 deadline_exceeded` | Timeout reached before a result came back |
  | `502 upstream_error` | Non-retryable model error, or retries exhausted |

- **`GET /v1/models`** lists the models from config, in OpenAI format.
- **Not supported yet:** `stream: true` returns 400.

---

## 2. Model registry (`models.yaml`)

**Adding a model means adding one YAML entry.** Gateway, workers and mock-llm all read the same file. A small script generates one Compose worker service per model from it.

```yaml
models:
  gpt-4o-mini:
    upstream:
      type: openai              # OpenAI-compatible passthrough (OpenAI, Fireworks, Gemini compat, vLLM)
      base_url: http://mock-llm:9000/openai
      model: gpt-4o-mini
      api_key_env: OPENAI_API_KEY
    limits:
      max_concurrency: 40       # in-flight calls across ALL workers -> 20 activity slots per replica
      rpm: 3000                 # -> task-queue rate limit of 50/s, enforced by the Temporal server
    timeouts:
      attempt_ms: 15000         # start_to_close: one upstream call
    retry:
      max_attempts: 3
    workers:
      replicas: 2
    mock:                       # mock-llm sleeps time_per_out_token_ms x output tokens
      time_per_out_token_ms: 4  # small model -> fast
      error_rate: 0.01

  claude-sonnet:
    upstream: { type: anthropic, base_url: http://mock-llm:9000/anthropic, model: claude-sonnet, api_key_env: ANTHROPIC_API_KEY }
    limits:   { max_concurrency: 20, rpm: 1000 }
    workers:  { replicas: 2 }
    mock:     { time_per_out_token_ms: 20, error_rate: 0.02 }    # large model -> slow

  llama-70b:
    upstream: { type: openai, base_url: http://mock-llm:9000/openai, model: llama-70b, api_key_env: FIREWORKS_API_KEY }
    limits:   { max_concurrency: 8, rpm: 600 }
    workers:  { replicas: 1 }
    mock:     { time_per_out_token_ms: 12, error_rate: 0.01 }    # mid-size model

  # A mock model can be one line; everything else is defaulted
  # (mock endpoint, max_concurrency 10, rpm 600, 1 replica). Apply with `make deploy`.
  tiny-1b: { mock: { time_per_out_token_ms: 2 } }
```

**How the config maps onto Temporal:**

| Config | Temporal mechanism | Scope |
|---|---|---|
| model name | Task queue `model-<name>` | One per model |
| `limits.rpm` | Task-queue activities-per-second limit = `rpm / 60` | **Global.** The server enforces it across all workers of the model. |
| `limits.max_concurrency` | Max concurrent activity slots per worker = `max_concurrency / replicas` | Per replica. Temporal has no queue-wide concurrency cap, so we split it. If a replica dies, capacity drops; it never goes over the limit. |
| `X-Priority` | Priority key: P0=1, P1=3 (Temporal's default), P2=4. Batch items use 5. | Per request |
| `X-User-Id` | Fairness key (needs `matching.enableFairness` on the server, set in docker-compose.yml) | Per request |
| `X-Timeout-Ms` | Absolute deadline = arrival time + timeout. Becomes `schedule_to_close_timeout` and is also passed to the activity, which aborts the in-flight model call when it passes. | Per request. Covers queue wait plus all attempts. |
| `timeouts.attempt_ms` | `start_to_close_timeout` | Per attempt |
| `retry.max_attempts` | `RetryPolicy` | Per request |

Scaling goes through `workers.replicas` in the YAML. A manual `docker compose --scale` would overshoot the concurrency limit, although the rpm limit would still hold.

---

## 3. Architecture

```mermaid
flowchart LR
    client["Clients<br/>curl · OpenAI SDK · k6"]
    lb["nginx LB"]
    gw["Gateway pods x3<br/>validate · start activity · await result"]
    cfg["models.yaml<br/>registry + limits"]

    subgraph temporal["Temporal dev server - SQLite file on a volume"]
        direction TB
        tq1["task queue<br/>model-gpt-4o-mini"]
        tq2["task queue<br/>model-claude-sonnet"]
        tq3["task queue<br/>model-llama-70b"]
        ui["Web UI :8233"]
    end

    w1["Workers gpt-4o-mini<br/>x2, 20 slots each"]
    w2["Workers claude-sonnet<br/>x2, 10 slots each"]
    w3["Workers llama-70b<br/>x1, 8 slots"]

    subgraph up["Model endpoints - mock-llm locally"]
        u1["gpt-4o-mini"]
        u2["claude-sonnet"]
        u3["llama-70b"]
    end

    prom["Prometheus + Grafana"]

    client --> lb --> gw
    gw -- "start standalone activity<br/>priority key + timeouts" --> tq1
    gw --> tq2
    gw --> tq3
    tq1 -- "dispatch to polling worker" --> w1
    tq2 --> w2
    tq3 --> w3
    w1 --> u1
    w2 --> u2
    w3 --> u3
    temporal -. "activity result" .-> gw
    cfg -.-> gw
    cfg -.-> w1 & w2 & w3
    prom -. "scrape /metrics" .-> gw
    prom -.-> w1 & w2 & w3
    prom -.-> temporal
```

### Components

| Component | Responsibility | Key details |
|---|---|---|
| **nginx** | Load-balances clients across gateway pods | Round-robin. `max_fails` removes dead pods from rotation. |
| **Gateway** (x3) | Validates requests, starts one **Standalone Activity** per request, waits for its result | Stateless and never calls models itself, so it scales independently of model capacity. Uses the request ID as the activity ID. Many concurrent result waits share a single gRPC connection to Temporal. |
| **Admission** (in gateway) | Every valid request is admitted. Its deadline is the only limit. | There is **no queue cap by default**. As long as a request can still finish within `X-Timeout-Ms`, it gets its chance at inference. Temporal enforces the deadline: a task whose `schedule_to_close` passes while it is queued is dropped by the server and never reaches a worker, so no inference is wasted on it. A background poller still reads **backlog per priority key** (`DescribeTaskQueue` with `report_stats`) every second. That feeds the dashboard and an **optional** `max_backlog` safety cap, which protects Temporal storage from unbounded growth. |
| **Temporal server** | Holds the per-model queues, dispatches by priority, enforces the rate limit, applies timeouts and retries, persists every request | A task that waits past its `schedule_to_close` deadline times out on the server and never reaches a worker. The Web UI shows every request, its attempts and its errors. |
| **Model workers** (per model) | The only callers of their model | Poll `model-<name>` with a fixed number of activity slots. The activity calls the upstream and **heartbeats every 1 s from a background task**, so a crashed worker is detected in about 3 s and a cancellation from the gateway arrives within about 1–2 s. The activity's context ends at the client's absolute deadline (passed in the input), which **aborts the in-flight HTTP call to the model**. It returns `{completion, queue_ms, upstream_ms}`, where `queue_ms = started_time - scheduled_time` from the activity info. |
| **Upstream adapters** (in worker) | Translate to each provider's API | `openai` is a passthrough, since Fireworks and Gemini also expose OpenAI-compatible APIs. `anthropic` translates between chat.completions and Messages. 429 → retryable error with `next_retry_delay = Retry-After`. 5xx/timeout → retryable. 4xx → non-retryable. |
| **mock-llm** | Fake endpoints for every model in `models.yaml`: `/openai/v1/chat/completions` and `/anthropic/v1/messages` | Sleeps `time_per_out_token_ms × output tokens` (output = prompt tokens, capped by `max_tokens`), has an error rate, and **returns 429 when that model's `max_concurrency` is exceeded**. Its 429 count should stay at 0 if the gateway works. `POST /admin/fault` changes error rate or speed at runtime. |
| **Prometheus + Grafana** | Metrics and dashboards | Section 6. Logs are structured JSON with `request_id` in both gateway and worker. |

**Why Temporal instead of a hand-rolled queue:**
- Per-model task queues, priority dispatch, a global rate limit, deadline-aware timeouts, retries, crash recovery and a per-request UI all come built in.
- The local dev server runs the same code paths as production.
- The cost: every request is written to Temporal's database. That adds a few tens of milliseconds, which is small next to 0.5 to 5 second model calls. It also makes the Temporal server a capacity component we have to measure.

---

## 4. Sync flow

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway pod
    participant T as Temporal server
    participant W as Worker for model X
    participant U as Upstream model X

    C->>G: POST /v1/chat/completions (X-Priority, X-Timeout-Ms)
    G->>G: model in registry? deadline = arrival + timeout, priority P0/P1/P2 to key 1/3/5, fairness key = X-User-Id
    alt optional max_backlog cap set and exceeded (off by default)
        G-->>C: 429 queue_full + Retry-After
    else admitted (default: always)
        G->>T: start standalone activity (id = request_id, task queue model-X, priority key, schedule_to_close = timeout)
        T-->>G: accepted and persisted
        G->>T: await result (long-poll)
        W->>T: poll model-X (when a slot is free, within the rate limit)
        T-->>W: highest-priority task
        W->>U: POST chat completion (start_to_close = attempt timeout)
        alt success
            U-->>W: completion
            W->>T: complete activity {completion, queue_ms, upstream_ms}
            T-->>G: result
            G-->>C: 200 chat.completion + X-Queue-Ms
        else 429 / 5xx / attempt timeout, budget remains
            W->>T: fail attempt (next_retry_delay = Retry-After if given)
            T->>T: reschedule the same task on model-X
        else deadline reached (queued too long, slow model, or out of retries)
            W->>U: abort in-flight call (activity context deadline)
            G->>T: cancel activity (removes it if still queued)
            G-->>C: 504 deadline_exceeded at the deadline
        end
    end
```

**What priority means:**
- Priority decides which task is dispatched to the next free worker slot.
- It never preempts a call already in flight.
- Under overload, every request still gets its chance. P0 tasks are dispatched first, so P0 queue wait stays flat until the model is saturated by P0 traffic alone.
- Within one priority, the **fairness key** (`X-User-Id`) interleaves users, so one user's burst cannot starve other users of the same priority.
- P2 waits behind everything else. If its deadline passes while it is queued, Temporal drops it (504) before any inference is done. **Lower-priority work should therefore be sent with a longer timeout**: it then rides out bursts and completes once higher-priority traffic subsides. The load tests in section 5 demonstrate this.

---

## 5. Scaling and saturation

| Tier | How it scales | Saturates when |
|---|---|---|
| Gateway | Horizontally, stateless | CPU or connections run out. Cheap to add pods. |
| Workers (per model) | `workers.replicas`, **up to the model's limit** | The model's own ceiling is reached |
| Temporal dev server | Single process with SQLite | Persistence write throughput runs out. **Likely the first shared bottleneck** at high total RPS across all models. |

A model's ceiling is `throughput_max = min(max_concurrency / avg_latency, rpm / 60)`. Mock latency is `time_per_out_token_ms × output tokens`. For `gpt-4o-mini` (4 ms/token) with 75 output tokens, latency is 0.3 s, giving min(40 / 0.3 s, 3000 / 60) = min(133, 50) = **50 rps**. The rpm limit binds first.

Load tests ramp past that ceiling. Expected behavior beyond it:
- Throughput flattens at the ceiling.
- Backlog and queue wait rise.
- P2 starts timing out (504) first, then P1. Nothing is rejected early.
- P0 p99 holds.

Adding workers past the ceiling does not help. A separate test pushes total load across all models to find the Temporal server's own saturation point.

---

## 6. Observability

| Where | Metric | Why |
|---|---|---|
| Gateway | `gateway_requests_total{model, priority, code}`, `gateway_request_duration_seconds` histogram, `gateway_queue_wait_seconds` histogram, `gateway_shed_total{model, priority}`, `gateway_inflight`, `gateway_breaker_open` | RED metrics (rate, errors, duration) plus the main saturation signal (queue wait) |
| Gateway (backlog poller) | `gateway_task_queue_backlog{model, priority_key}`, `gateway_task_queue_backlog_age_seconds{model}` | Shows backlog building up before latency degrades |
| Worker | `worker_slots_busy / worker_slots_total` (**utilization**), `worker_queue_wait_seconds` (schedule-to-start), `worker_upstream_latency_seconds`, `worker_upstream_requests_total{model, code}` | Shows when a model is saturated, and separates model slowness from queueing |
| Temporal server | `--metrics-port` scrape: `persistence_latency`, `service_latency`, `approximate_backlog_count` | Shows when the shared server is saturated |
| mock-llm | `mock_limit_exceeded_total{model}`, `mock_inflight{model}` | `mock_limit_exceeded_total` should always be 0. This proves we respect rate limits. |

Prometheus finds every container labelled `prometheus.scrape=true` through Docker service discovery, so new models and replicas are scraped with no config change. The Grafana dashboard **LLM Gateway** is provisioned automatically at http://localhost:3000.
| Temporal Web UI (http://localhost:8233/namespaces/default/activities) | Per-request history: attempts, errors, timings | Debugging individual requests |

The Grafana dashboard has one row per model (rps by status, p50/p95/p99 by priority, backlog, slot utilization) and one row for the Temporal server.

---

## 7. Fault tolerance

**Replicas:**
- Gateway x3 behind nginx.
- Workers with ≥2 replicas per model where the limit allows.
- `restart: unless-stopped` on every service.
- `/healthz` for liveness and `/readyz` for readiness. Readiness includes a Temporal health check.
- Temporal runs with `--db-filename` on a named volume. The dev server is in-memory by default, so without this a restart would lose state.

| Failure | Detected by | Behavior | Recovery |
|---|---|---|---|
| **Gateway pod dies** | nginx `max_fails`, Docker healthcheck | Its waiting clients get 502 and retry; other pods keep serving. Its activities still finish and their results are stored in Temporal. If the client sends an `Idempotency-Key`, it is used as the activity ID, so a retry picks up the existing result instead of calling the model a second time. | Docker restarts the pod; nginx re-adds it. |
| **Worker dies mid-call** | Heartbeat timeout (~3 s) | Temporal retries the attempt on another worker if time remains. Delivery is **at-least-once**: the model may be called twice, the trade-off for not losing requests. | Remaining replicas continue under the limit. Docker restarts the worker. |
| **Model returns 429** | Activity error | Retried after `Retry-After` via `next_retry_delay`, within the request's deadline | Automatic |
| **Model returns 5xx / times out** | Activity error, `start_to_close` | Exponential-backoff retries within `schedule_to_close`. 4xx is non-retryable and fails fast. | Automatic |
| **Model fully down** | Each gateway pod tracks the failure rate of results per model | A local circuit breaker per pod returns 503 fast instead of queueing doomed work | Half-open probe after cooldown |
| **Overload** | Backlog stats, queue wait | Every request is admitted, and priority decides dispatch order. Tasks that pass their deadline while queued time out on the server (504) and never reach a worker, so no inference is wasted. The optional `max_backlog` cap can be turned on to protect Temporal storage. | Add workers up to the limit; raise model limits if the account allows. |
| **Temporal server down** | `/readyz` | All requests return 503 fast. Running activities cannot complete. | Restart. State survives in the SQLite file. Production would use a multi-node cluster or Temporal Cloud. |
| **Deploy (SIGTERM)** | n/a | Gateway: fails `/readyz` and drains its waiting requests. Worker: stops polling and finishes in-flight activities within the graceful-shutdown timeout. | Rolling restart |

**Durability:**
- Every admitted request is persisted by Temporal before the gateway waits on it. It survives worker crashes and is retried within its deadline.
- The client's HTTP connection is not durable. If the gateway pod holding it dies, the client must retry. An `Idempotency-Key` makes that retry free.

**Known single points of failure (local setup):** one Temporal dev server and one nginx.

---

## 8. Load test results

### Tests 1–3: one model, overloaded

All three tests send identical traffic to `gpt-4o-mini`: 80 req/s for 20 s against a 50 req/s ceiling. The mix is 20% interactive, 30% standard and 50% background, from 20 users. Only the headers change between tests. Run them with `make lt-compare`.

| Test | Headers (interactive / standard / background) | interactive | standard | background | **Total success** |
|---|---|---|---|---|---|
| 1. baseline | P1+5s / P1+5s / P1+5s | 36.5% | 37.7% | 36.7% | **36.9%** |
| 2. timeouts | P1+5s / P1+15s / P1+30s | 33.1% | 100% | 100% | **86.6%** |
| 3. priority | P0+5s / P1+15s / P2+30s | 100% (p99 2.3 s) | 100% (p99 2.2 s) | 100% (p99 13.3 s) | **100%** |

**Test 1, uniform short timeouts: goodput collapses.**
- The queue is FIFO within a priority. Once the backlog exceeds 5 s, every task a worker picks up is close to its deadline.
- Inference then pushes it past the deadline, the call is aborted, and the slot is wasted.
- Only 37% succeed, even though the model runs at full speed.

**Test 2, longer timeouts for background work.**
- Background work now survives the burst and completes as the backlog drains after it.
- Interactive requests still sit behind it in FIFO order and fail.

**Test 3, priority plus timeouts.**
- Urgent work jumps the queue: P0 and P1 succeed with ~1 s p50.
- P2 waits up to ~13 s but is within its 30 s budget, so everything succeeds.
- Takeaway: **giving lower-priority work a longer timeout turns a burst into a delay instead of a failure.**

### Test 4: every model at ~1.5× capacity for 15 s (`make lt-4-all-models`)

- **Success:** 99.2% overall, ranging from 96.9% to 100% per model.
- **P0 latency:** p99 3.7 s.
- **P2 latency:** p99 18 s, within its 30 s budget.
- **Failures:** 11 P0 requests exceeded their 5 s budget, mostly on `claude-sonnet`, whose inference alone takes 1.5 s.

### What broke under load, and what changed

| # | What broke | Fix |
|---|---|---|
| 1 | Count-based backlog caps admitted requests that then timed out anyway: 200 queued tasks at 50/s is a 4 s wait. Result: 504s after the full wait. | Removed the caps (now an optional safety valve). The deadline is the only limit, and priority plus per-class timeouts decide who succeeds. |
| 2 | Same priority with the same short timeout collapsed goodput (test 1) | Per-class timeouts and P0/P1/P2 (tests 2–3) |
| 3 | **nginx ran out of file descriptors.** Each waiting request holds 2 sockets for up to 30 s, which produced `socket() failed (24)` and 500s. | `worker_rlimit_nofile` / `ulimits` raised to 65535 |
| 4 | Priority ordering was only approximate. Temporal splits a task queue into 4 partitions and orders by priority per partition, so P0 p99 was 10 s in test 4. | 1 partition per task queue (P0 p99 dropped to 3.7 s; this run also had fix 3) |
| 5 | Deadline timeouts were reported as 502. The gRPC deadline reached Temporal before the gateway's own timer fired, so the error was a stream reset, not a timeout. | Classify by the clock: if the deadline has passed, return 504 |
| 6 | Retries could run past the client's deadline. The SDK derives the activity deadline from the current attempt's schedule time. | Pass the absolute deadline in the activity input; the activity context ends there and aborts the in-flight call |
| 7 | `claude-sonnet` took 20 s in the mock. The Anthropic adapter defaults `max_tokens` to 1024, and the mock used it as the output length. | Mock output = prompt length capped by `max_tokens` |

---

# Part 2: Adding a batch endpoint

A user uploads a JSONL file of chat requests to the blob store and creates a batch pointing at it. The batch then completes in the background, using only **spare** model capacity. The client polls for status and downloads a results file.

**Batch reuses the sync path: the same per-model task queues, the same workers and the same `ChatCompletion` activity.** The only new pieces are a batch service, SQLite, a blob store and a Temporal workflow.

## Architecture (batch components highlighted)

```mermaid
flowchart LR
    client["Clients<br/>curl · OpenAI SDK · k6"]
    lb["nginx LB"]
    gw["Gateway pods x3<br/>sync: validate · start activity · await"]
    bsvc["Batch service<br/>/v1/files · /v1/batches<br/>+ BatchWorkflow worker"]
    db[("SQLite<br/>batches · items · files")]
    blob[("Blob store<br/>input + output JSONL")]

    subgraph temporal["Temporal dev server"]
        direction TB
        bq["task queue: batch<br/>BatchWorkflow"]
        tq1["task queue<br/>model-gpt-4o-mini"]
        tq2["task queue<br/>model-claude-sonnet"]
        tq3["task queue<br/>model-llama-70b"]
    end

    w1["Workers gpt-4o-mini"]
    w2["Workers claude-sonnet"]
    w3["Workers llama-70b"]
    mock["mock-llm"]

    client --> lb
    lb -- "/v1/chat/completions" --> gw
    lb -- "/v1/files, /v1/batches" --> bsvc
    bsvc --> db
    bsvc --> blob
    bsvc -- "start workflow / cancel" --> bq
    bq -- "Ingest · Dispatch · Finalize" --> bsvc
    gw -- "P0/P1/P2 (keys 1/3/4)" --> tq1
    bsvc -- "batch items, key 5, only when no sync backlog" --> tq1
    bsvc --> tq2
    bsvc --> tq3
    gw --> tq2
    gw --> tq3
    tq1 --> w1
    tq2 --> w2
    tq3 --> w3
    w1 --> mock
    w2 --> mock
    w3 --> mock

    classDef batch fill:#fde68a,stroke:#b45309,stroke-width:3px,color:#000
    class bsvc,db,blob,bq batch
```

## API (OpenAI Batch API shape)

```bash
# 1. upload a JSONL blob: one {"custom_id","method","url","body"} per line
curl -s -F purpose=batch -F file=@batch.jsonl localhost:8080/v1/files      # -> {"id":"file-...","blob_path":...}
# 2. create the batch, pointing at the blob (input_file_id, or input_blob_path inside the blob store)
curl -s localhost:8080/v1/batches -H 'X-User-Id: alice' -d '{"input_file_id":"file-...","endpoint":"/v1/chat/completions","completion_window":"24h"}'
# 3. poll
curl -s localhost:8080/v1/batches/batch_...                                  # status + request_counts
# 4. download results
curl -s localhost:8080/v1/files/file-out-batch_.../content
# cancel (owner only)
curl -s -X POST localhost:8080/v1/batches/batch_.../cancel -H 'X-User-Id: alice'
```

## Components added

| Component | Responsibility |
|---|---|
| **Batch service** (`cmd/batch`) | Serves the Files + Batches API, owns SQLite and the blob store, and runs the Temporal worker for `BatchWorkflow`. nginx routes `/v1/files` and `/v1/batches` to it. Single replica, because SQLite has a single writer. |
| **SQLite** | `files`, `batches(id, owner, status, ...)`, `items(batch_id, idx, custom_id, model, body, status, response, error)`. Item state: `pending → submitted → completed / failed / cancelled`. |
| **Blob store** | A volume holding the input JSONL and the output JSONL (OpenAI batch output format). |
| **BatchWorkflow** (one per batch, workflow ID = batch ID) | Runs three activities in order: **Ingest** (blob into SQLite, idempotent), **Dispatch** (long-running, heartbeats, unlimited retries), **Finalize** (write the output blob, mark the batch completed or cancelled). |

## Batch semantics

- **No timeout and no priority.** Every item gets priority key **5**, below every sync class (P0=1, P1=3, P2=4). Items have no `schedule_to_close`, only a per-attempt timeout.
- **Unlimited retries** with backoff from 1 s up to 60 s. Only a non-retryable bad request marks an item `failed`.
- **Only the owner can cancel.** `POST /v1/batches/{id}/cancel` requires the same `X-User-Id`. It cancels the workflow, which cancels the Dispatch activity. Dispatch then cancels every outstanding item activity and marks the remaining items `cancelled`, and Finalize still writes the partial output.
- **Fairness:** the fairness key is `batch-<owner>`, so batches from different users share spare capacity fairly.

## Keeping batch from affecting sync requests

1. **Priority:** when a worker slot frees up, Temporal always dispatches queued sync tasks (keys 1–4) before batch tasks (key 5).
2. **Backpressure from the task queue:** every 500 ms, Dispatch reads `DescribeTaskQueue` per-priority backlog for each model.
   - **Sync backlog > 0:** pause. No new batch items are added (`batch_paused{model}=1`).
   - **Sync backlog = 0:** top up the batch backlog to about **2 s of work** (`ceil(rps × 2)`), and cap in-flight batch items at `max_concurrency + target`.

   So batch fills the queue as fast as the model can take it while it's idle, and backs off as soon as sync traffic queues.
3. **Headroom in worker slots:** `max_concurrency` has 25% headroom over `rps × p99 latency` (Part 1, section 2).
   - Batch can use the full rpm, but it can't occupy every slot.
   - The rpm rate limit is the only shared resource, and it is handed out in priority order.
   - A sync request waits at most one dispatch interval behind batch work.

## Fault tolerance (batch)

| Failure | Behavior |
|---|---|
| Batch service crashes | Temporal retries Dispatch. Dispatch **re-attaches** to items already `submitted` (activity ID = `<batch>-<idx>`, duplicates rejected), so no model call is repeated, then continues with `pending` items. Accepted batches are durable in SQLite plus Temporal. |
| Model worker crashes | Same as sync: the item activity is retried, without limit. |
| Model down for a long time | Items keep retrying with backoff up to 60 s until the model recovers or the user cancels. |

## Known limits / next steps

- Several batches for the same model each read the same batch backlog, so together they can overshoot the 2 s target. A shared per-model dispatcher would fix this.
- SQLite plus a single batch-service replica is a single point of failure. Production would use Postgres plus object storage (S3/GCS) and multiple replicas.
- Batch items are submitted one RPC at a time. Very large batches would need bulk submission or a child workflow per chunk.

---

## Part 1 addendum: how `max_concurrency` is derived

```
max_concurrency = ceil( rpm/60  ×  p99_latency_s  ×  1.25 )      # Little's law + 25% headroom
p99_latency_ms  = time_per_out_token_ms × 256                      # default for mocks (a full 256-token answer)
slots per worker replica = ceil(max_concurrency / replicas)
```

Little's law: in-flight = arrival rate × time in system. With `rps × p99` slots, the workers can sustain the **full rpm even when every call is slow**, so the rpm limit, not worker slots, is what binds. The 25% headroom keeps slots free for sync requests while batch runs at full rate.

| Model | rpm | p99 latency | max_concurrency |
|---|---|---|---|
| gpt-4o-mini | 3000 | 4 ms × 256 = 1.02 s | ceil(50 × 1.02 × 1.25) = 64 |
| claude-sonnet | 1000 | 20 ms × 256 = 5.12 s | ceil(16.7 × 5.12 × 1.25) = 107 |
| llama-70b | 600 | 12 ms × 256 = 3.07 s | ceil(10 × 3.07 × 1.25) = 39 |
| tiny-1b | 600 | 2 ms × 256 = 0.51 s | ceil(10 × 0.51 × 1.25) = 7 |

Set `max_concurrency` explicitly only for a provider with a hard concurrency cap. Explicit caps are split across replicas rounding down, so they are never exceeded.
