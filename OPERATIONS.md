# How to Operate

Run every command from the repo root.

## Start and stop

```bash
make up                 # build and start everything
make down               # stop everything
make down ARGS=-v       # stop and wipe all Temporal data
```

## Check it's working

```bash
make ps                 # all containers should be "running" / "healthy"
make smoke              # one request to every model -> expect 200s
```

## Where to look

| What | URL |
|---|---|
| Dashboard | http://localhost:3000 |
| Every request (Temporal) | http://localhost:8233/namespaces/default/activities |
| Raw metrics | http://localhost:9090 |

## Send a request

```bash
curl -s http://localhost:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Priority: P0" \
  -H "X-User-Id: alice" \
  -H "X-Timeout-Ms: 5000" \
  -d '{"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}'
```

- `X-Priority`: `P0` (most urgent), `P1` (default) or `P2`
- `X-Timeout-Ms`: how long you are willing to wait. Give P2 work a long timeout.
- `X-User-Id`: who is calling. Requests of the same priority are shared fairly between users.

## Add a mock model

1. Add one line to `models.yaml`:
   ```yaml
     my-model: { mock: { time_per_out_token_ms: 15 } }
   ```
2. Deploy:
   ```bash
   make deploy
   ```
3. Test it:
   ```bash
   make smoke
   ```

Defaults: 10 concurrent calls, 600 requests/min, 1 worker. Override them with `limits:` and `workers:`, using the existing models as examples.

## Change or remove a model

Edit or delete its entry in `models.yaml`, then run `make deploy`.

| To change | Edit |
|---|---|
| Speed | `mock.time_per_out_token_ms` |
| Concurrency limit | `limits.max_concurrency` |
| Requests per minute | `limits.rpm` |
| Number of workers | `workers.replicas` |

## Load tests

```bash
make lt-compare         # runs tests 1-3 back to back (~3 min) and prints the three tables
make lt-1-baseline      # 1: everyone P1, same 5s timeout
make lt-2-timeouts      # 2: everyone P1, timeouts 5s / 15s / 30s by class
make lt-3-priority      # 3: P0+5s / P1+15s / P2+30s
make lt-4-all-models    # 4: every model overloaded at once for 15s
make lt-5-batch         # 5: one batch (1000 items) to completion: make lt-5-batch ITEMS=3000 MODELS=gpt-4o-mini,tiny-1b
make lt-6-batch-isolation  # 6: 3000-item batch + test 3 on the same model at once (compare with lt-3 alone)
make loadtest-quick     # 30s ramp past the ceiling
```

Tests 1-3 send identical traffic (80 req/s for 20s at gpt-4o-mini, whose ceiling is 50 req/s). Only the headers change. Results are saved in `loadtest/results/`.

Watch the dashboard while it runs.

## Break things

```bash
# a model starts failing 80% of the time
curl -s localhost:9000/admin/fault -d '{"model":"claude-sonnet","error_rate":0.8}'

# a model gets 10x slower
curl -s localhost:9000/admin/fault -d '{"model":"gpt-4o-mini","time_per_out_token_ms":40}'

# undo all faults (mock reloads models.yaml)
docker compose -f docker-compose.yml -f docker-compose.workers.yml restart mock-llm

# crash a gateway pod or a worker, then bring it back
docker kill mercor-gateway-2
docker kill mercor-worker-gpt-4o-mini-1
make up
```

## Logs

```bash
make logs SVC=gateway
make logs SVC=worker-gpt-4o-mini
make logs SVC=mock-llm
```

## Batch jobs

```bash
# 1. upload a JSONL file (one {"custom_id","method","url","body"} per line)
curl -s -F purpose=batch -F file=@batch.jsonl localhost:8080/v1/files
# 2. start the batch (use the file id from step 1)
curl -s localhost:8080/v1/batches -H 'X-User-Id: alice' -d '{"input_file_id":"file-..."}'
# 3. check progress
curl -s localhost:8080/v1/batches/batch_...
# 4. download results when status is "completed"
curl -s localhost:8080/v1/files/file-out-batch_.../content
# cancel (only the same X-User-Id can cancel)
curl -s -X POST localhost:8080/v1/batches/batch_.../cancel -H 'X-User-Id: alice'
```

Batch runs at the lowest priority and pauses automatically while synchronous requests are queued.
