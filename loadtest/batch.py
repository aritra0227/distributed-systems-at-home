#!/usr/bin/env python3
"""Batch load test: generate a JSONL file, upload it, start a batch, and poll it to completion.

  python3 loadtest/batch.py --items 1000 --models gpt-4o-mini
  python3 loadtest/batch.py --items 3000 --models gpt-4o-mini,tiny-1b --user loadtest

Prints progress every second and a summary (elapsed time, items/s, completed/failed).
Standard library only.
"""
import argparse
import json
import sys
import time
import urllib.request

p = argparse.ArgumentParser()
p.add_argument("--base", default="http://localhost:8080")
p.add_argument("--items", type=int, default=1000)
p.add_argument("--models", default="gpt-4o-mini", help="comma-separated; items are spread round-robin")
p.add_argument("--chars", type=int, default=300, help="prompt length in characters")
p.add_argument("--max-tokens", type=int, default=75)
p.add_argument("--user", default="batch-loadtest")
args = p.parse_args()


def call(method, path, body=None, headers=None):
    req = urllib.request.Request(args.base + path, data=body, method=method, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


models = args.models.split(",")
lines = [
    json.dumps({
        "custom_id": f"item-{i}", "method": "POST", "url": "/v1/chat/completions",
        "body": {"model": models[i % len(models)], "max_tokens": args.max_tokens,
                 "messages": [{"role": "user", "content": "x" * args.chars}]},
    })
    for i in range(args.items)
]
f = call("POST", "/v1/files", "\n".join(lines).encode())
b = call("POST", "/v1/batches", json.dumps({"input_file_id": f["id"], "completion_window": "24h"}).encode(),
         {"Content-Type": "application/json", "X-User-Id": args.user})
bid = b["id"]
print(f"batch {bid}: {args.items} items -> {', '.join(models)}", flush=True)

start = time.time()
while True:
    time.sleep(1)
    b = call("GET", f"/v1/batches/{bid}")
    c = b["request_counts"]
    el = time.time() - start
    print(f"[{el:5.0f}s] {b['status']:<12} done={c['completed']:<6} in_flight={c['in_flight']:<5} "
          f"pending={c['pending']:<6} failed={c['failed']}", flush=True)
    if b["status"] in ("completed", "cancelled", "failed"):
        break

el = time.time() - start
print(f"\n=== BATCH {bid} ===\nstatus={b['status']}  items={c['total']}  completed={c['completed']}  "
      f"failed={c['failed']}  elapsed={el:.1f}s  throughput={c['completed'] / el:.1f} items/s\n"
      f"output: {args.base}/v1/files/{b.get('output_file_id', '')}/content", flush=True)
sys.exit(0 if b["status"] == "completed" else 1)
