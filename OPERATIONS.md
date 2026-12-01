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
  -H "X-Priority: high" \
  -H "X-Timeout-Ms: 5000" \
  -d '{"model": "gpt-4o-mini", "messages": [{"role": "user", "content": "hi"}]}'
```

- `X-Priority`: `high`, `normal` or `low`
- `X-Timeout-Ms`: how long you are willing to wait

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

## Load test

```bash
make loadtest-quick                          # 30 seconds, gpt-4o-mini
make loadtest-quick MODEL=claude-sonnet      # another model
make loadtest                                # longer: 3.5 minutes
```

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
