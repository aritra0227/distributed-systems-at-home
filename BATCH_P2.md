# P2: Batch Endpoint (planned, not built)

The batch API extends the synchronous path described in [DESIGN.md](DESIGN.md). It reuses the same per-model Temporal task queues and workers.

## API

Follow OpenAI's real Batch API:

1. The client uploads a JSONL file through `POST /v1/files` (`purpose=batch`). Each line is `{custom_id, method: "POST", url: "/v1/chat/completions", body}`.
2. The client creates the batch: `POST /v1/batches {input_file_id, endpoint: "/v1/chat/completions", completion_window: "24h"}`.
3. The client polls `GET /v1/batches/{id}`, then downloads the output file.

## Design

- **One workflow per batch** (workflow ID = batch ID). The gateway starts it and returns `202`, so the batch is durable from the moment it is accepted.
- **Same task queues, same workers:** the workflow schedules one activity per item on `model-<name>`, using the **lowest priority key**. Sync `low` moves to key 4 so that batch sits strictly below every sync request.
- **Rate limits stay correct with no extra work:** the per-model rate limit is enforced by the Temporal server and slot limits by the workers, so batch and sync share them automatically.
- **Windowed fan-out:** the workflow keeps at most N items in flight per batch, rather than enqueuing everything at once. This limits workflow history size and avoids a huge backlog.
- **Admission must ignore batch backlog:** sync admission currently uses the total backlog, so queued batch tasks would cause sync requests to be shed. Fix by using per-priority backlog stats, or by limiting batch to the windowed in-flight count.
- **Results:** stored per item in the workflow, or written to SQLite by a final activity. `GET /v1/batches/{id}` reads progress with a workflow query.
- **Retries:** the batch activity's retry policy has a longer `schedule_to_close`, bounded by `completion_window`. Items that exhaust their retries are recorded as failed in the output.
