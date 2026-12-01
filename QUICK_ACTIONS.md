# Quick Actions

## 1. Get started

```bash
# one-time setup (macOS)
brew install go colima docker docker-compose docker-buildx temporal
mkdir -p ~/.docker && echo '{"cliPluginsExtraDirs": ["/opt/homebrew/lib/docker/cli-plugins"]}' > ~/.docker/config.json
colima start --cpu 6 --memory 8 --disk 40

git clone https://github.com/aritra0227/distributed-systems-at-home && cd distributed-systems-at-home
make up        # build and start everything
make smoke     # one request per model -> expect 200s
```

| What | URL |
|---|---|
| Gateway | http://localhost:8080 |
| Dashboard | http://localhost:3000 |
| Every request (Temporal UI) | http://localhost:8233/namespaces/default/activities |

## 2. Run each load test

| Command | What it shows | Time |
|---|---|---|
| `make lt-1-baseline` | 80 req/s at gpt-4o-mini (ceiling 50/s), everyone P1 with a 5 s timeout. Most requests fail. | ~50 s |
| `make lt-2-timeouts` | Same traffic, timeouts 5 s / 15 s / 30 s by class | ~50 s |
| `make lt-3-priority` | Same traffic, P0+5 s / P1+15 s / P2+30 s: everything succeeds | ~50 s |
| `make lt-compare` | Runs 1–3 back to back and prints the three tables | ~3 min |
| `make lt-4-all-models` | Every model at ~1.5× capacity for 15 s | ~35 s |
| `make loadtest-quick` | 30 s ramp past the ceiling | ~35 s |

Results are printed and also saved in `loadtest/results/`.

Change a test with variables:

```bash
make lt-1-baseline MODEL=claude-sonnet RATE=25 DURATION=30s
```

## 3. Add a model

Add one line to `models.yaml`:

```yaml
  my-model: { mock: { time_per_out_token_ms: 15 } }
```

Then:

```bash
make deploy    # generate + start the model's worker, rolling-restart mock-llm and gateways
make smoke     # my-model should return 200
```

- **Defaults:** rpm 600 and 1 worker replica. `max_concurrency` is derived from rpm.
- **Overrides:** add `limits: { rpm: ... }` or `workers: { replicas: ... }`.
- **Dashboard:** the model appears in Grafana's model dropdown automatically.

## 4. Run a batch load test

```bash
make lt-5-batch                                   # 1000 items to gpt-4o-mini, polled to completion
make lt-5-batch ITEMS=3000 MODELS=gpt-4o-mini,tiny-1b
make lt-6-batch-isolation                         # 3000-item batch + sync test 3 on the same model at once
```

- **`lt-5-batch`** prints progress every second, then a summary: elapsed time, items/s, completed/failed and the output file URL.
- **`lt-6-batch-isolation`** runs a sync priority test while a batch is in progress, then prints the sync results next to `lt-3` run alone (run `make lt-3-priority` first).
  - **Measured:** sync success stays ~100% (99.8% vs 100% alone). Sync latency rises somewhat (P1 p99 2.2 s → 5.8 s). The batch pauses during the sync burst and finishes afterwards (3000/3000 in 98 s).

## Where data lives

| Store | Location | Responsible for |
|---|---|---|
| **Temporal's SQLite** (`temporal.db`) | `temporal-data` volume, inside the Temporal dev server | **Scheduling and durable execution.** Per-model task queues, plus every activity (one per sync request, one per batch item) with its priority, fairness key, timeouts, retry state and result. Also holds each `BatchWorkflow`'s history and the data the Temporal UI shows. Only Temporal reads or writes it. |
| **Batch SQLite** (`batch.db`) | `batch-data` volume, owned by the batch service | **Batch business state.** `files` (upload ID → blob path), `batches` (owner, status, input, output) and `items` (per-request state `pending → submitted → completed / failed / cancelled`, plus response or error). Answers `GET /v1/batches/{id}`, is where Dispatch resumes after a crash, and is the source for the output file. |
| **Blob store** | `batch-data` volume, `/data/blobs` | Raw input JSONL and generated output JSONL |
| **Prometheus** | Prometheus container | Metrics from gateways, workers, mock-llm, batch service and Temporal |

**Why two SQLite databases:**
- Temporal's store is internal to Temporal, so our data shouldn't live there.
- Batch results can be large. Putting them in workflow history would hit Temporal's history size limit.
- Sync requests need no database of ours: Temporal's record is enough, and the client holds the connection.
