# Distributed Systems at Home: LLM Inference Gateway

An OpenAI-compatible gateway in front of several LLMs. Each request carries a **priority** and a **timeout**. Each model has its own rate limits, its own **Temporal task queue** and its own **worker pool**, all defined in [`models.yaml`](models.yaml).

- Design, diagrams and fault tolerance: [DESIGN.md](DESIGN.md)
- Batch API (Part 2 of the design): [DESIGN.md](DESIGN.md#part-2-adding-a-batch-endpoint)
- **How to operate it: [OPERATIONS.md](OPERATIONS.md)**
- **Quick actions (start, load tests, add a model, batch): [QUICK_ACTIONS.md](QUICK_ACTIONS.md)**

```
client ──> nginx ──> gateway x3 ──(Standalone Activity, priority + deadline)──> Temporal task queue per model
                                                                                   │
                         mock model endpoints <── per-model worker pools <─────────┘
```

All model endpoints are **mocks** (`mock-llm`). No real provider is ever called. A mock sleeps `time_per_out_token_ms × output tokens` (output = prompt length in tokens, capped by `max_tokens`), so small models answer fast and large models answer slowly. It also enforces each model's concurrency limit, returning 429 above it.

---

## 1. Prerequisites (macOS)

Everything runs in Docker. Go is only needed to generate the per-model worker services.

```bash
brew install go colima docker docker-compose docker-buildx temporal

# Let the docker CLI find the compose/buildx plugins installed by Homebrew
mkdir -p ~/.docker
echo '{"cliPluginsExtraDirs": ["/opt/homebrew/lib/docker/cli-plugins"]}' > ~/.docker/config.json

# Start a Docker runtime: Colima, or Docker Desktop if you already have it
colima start --cpu 6 --memory 8 --disk 40
```

`temporal` (the CLI) is optional. It is handy for inspecting activities, e.g. `temporal activity list`.

## 2. Run it

```bash
make up       # generates docker-compose.workers.yml from models.yaml, builds, starts everything
make smoke    # one request per model
make ps       # container status
make down     # stop (make down ARGS=-v also wipes Temporal state)
```

| What | URL |
|---|---|
| Gateway (via nginx) | http://localhost:8080 |
| Temporal Web UI: every request (Standalone Activity), its attempts and errors | http://localhost:8233/namespaces/default/activities |
| **Grafana: "LLM Gateway" dashboard**, no login | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| mock-llm (fault injection) | http://localhost:9000 |

## 3. Send requests

```bash
curl -s http://localhost:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Priority: P0" \
  -H "X-User-Id: alice" \
  -H "X-Timeout-Ms: 5000" \
  -d '{"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}'

curl -s http://localhost:8080/v1/models
```

The official OpenAI SDK works too:

```python
client = OpenAI(base_url="http://localhost:8080/v1", api_key="local")
client.chat.completions.create(model="claude-sonnet", messages=[{"role": "user", "content": "hi"}],
                               extra_headers={"X-Priority": "P2", "X-Timeout-Ms": "30000", "X-User-Id": "alice"})
```

| Header | Values |
|---|---|
| `X-Priority` (request) | `P0` \| `P1` (default) \| `P2`. Maps to Temporal priority keys 1 / 3 / 4 (batch uses 5). Aliases: high / normal / low. |
| `X-User-Id` (request) | Fairness key: same-priority requests are interleaved across users so one user's burst can't hog a model |
| `X-Timeout-Ms` (request) | Default `30000`, range 100 to 120000. Covers queue wait plus all retries. At the deadline, the in-flight model call is aborted and you get a 504. |
| `Idempotency-Key` (request, optional) | A retry with the same key attaches to the existing execution instead of calling the model again. |
| `X-Queue-Ms`, `X-Upstream-Ms`, `X-Attempts`, `X-Request-Id` (response) | Where the time went |

| Status | Meaning |
|---|---|
| 429 `queue_full` | Only if the optional `max_backlog` cap is set in models.yaml (off by default) |
| 503 `model_unavailable` | Circuit breaker open |
| 504 `deadline_exceeded` | Timeout hit |
| 502 `upstream_error` | Retries exhausted |

## 4. Add a model

Add one line to `models.yaml`:

```yaml
  my-model: { mock: { time_per_out_token_ms: 15 } }
```

Then run `make deploy`. That does three things:
- generates and starts the model's worker service
- rolling-restarts mock-llm and the gateway pods so they load the new config
- lets Prometheus and the Grafana dashboard pick the model up automatically

Everything except the mock speed has defaults; see the comments in `models.yaml`.

## 5. Load test and find the saturation point

k6 runs in Docker on the stack's network. The ramp test (`make loadtest`, `make loadtest-quick`) ramps the arrival rate with a priority mix of 20% P0, 50% P1 and 30% P2. The scenario tests 1-4 are described in [OPERATIONS.md](OPERATIONS.md#load-tests).

```bash
make loadtest-quick                                  # ~30s: 20s ramp to 120 rps + 10s hold (gpt-4o-mini)
make loadtest                                        # gpt-4o-mini, ramp to 150 rps over 3m + 30s hold
make loadtest MODEL=claude-sonnet MAX_RPS=60 DURATION=2m CHARS=200 TIMEOUT_MS=10000
```

Expected ceiling: `min(max_concurrency / latency, rpm / 60)`. For gpt-4o-mini (4 ms/token) with 75 output tokens that is min(40 / 0.3 s, 50) = **50 rps**.

Watch the Grafana dashboard as the ramp passes the ceiling:
- Throughput flattens.
- Queue wait and backlog climb.
- P2 times out (504) first, then P1. Nothing is rejected early.
- P0 keeps succeeding.
- "Rate-limit violations" stays 0.

## 6. Break things

```bash
# make claude-sonnet fail 80% of the time -> retries, then breaker opens (503)
curl -s localhost:9000/admin/fault -d '{"model":"claude-sonnet","error_rate":0.8}'

# make gpt-4o-mini 10x slower -> queue builds, P2 times out first
curl -s localhost:9000/admin/fault -d '{"model":"gpt-4o-mini","time_per_out_token_ms":40}'

# kill a gateway pod or a worker mid-load
docker kill mercor-gateway-2
docker kill mercor-worker-gpt-4o-mini-1
```

## Layout

```
cmd/gateway      HTTP API, starts Standalone Activities, circuit breaker
cmd/worker       one process = one model; polls model-<name> task queue with N slots
cmd/mockllm      fake OpenAI + Anthropic endpoints with per-model latency and limits
cmd/gencompose   renders docker-compose.workers.yml from models.yaml
internal/llm     the ChatCompletion activity + provider adapters (openai passthrough, anthropic)
internal/config  models.yaml loader
deploy/          nginx and prometheus config
```
