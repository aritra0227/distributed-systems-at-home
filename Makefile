COMPOSE = docker compose -f docker-compose.yml -f docker-compose.workers.yml

.PHONY: compose up deploy down logs ps smoke build loadtest loadtest-quick lt-1-baseline lt-2-timeouts lt-3-priority lt-compare lt-4-all-models lt-5-batch lt-6-batch-isolation

compose:            ## regenerate per-model worker services from models.yaml
	go run ./cmd/gencompose

up: compose         ## build and start the whole stack
	$(COMPOSE) up -d --build

deploy: compose     ## apply models.yaml changes: start new/changed workers, rolling-restart mock-llm + gateway
	$(COMPOSE) up -d --build --remove-orphans
	$(COMPOSE) restart mock-llm
	@for c in $$($(COMPOSE) ps -q gateway); do \
	  echo "restarting gateway $$c"; docker restart $$c >/dev/null; sleep 3; \
	done
	@echo "deployed models:"; curl -s localhost:8080/v1/models; echo

down:               ## stop everything (add -v to also wipe Temporal state: make down ARGS=-v)
	$(COMPOSE) down $(ARGS)

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100 $(SVC)

build:
	go build ./...

smoke:              ## one request per model and priority
	@for m in $$(curl -s localhost:8080/v1/models | python3 -c "import json,sys; print(' '.join(d['id'] for d in json.load(sys.stdin)['data']))"); do \
	  curl -s -o /dev/null -w "$$m  %{http_code}  %{time_total}s\n" http://localhost:8080/v1/chat/completions \
	    -H 'Content-Type: application/json' -H 'X-Priority: high' -H 'X-Timeout-Ms: 10000' \
	    -d "{\"model\":\"$$m\",\"messages\":[{\"role\":\"user\",\"content\":\"hello from the smoke test\"}]}"; \
	done

loadtest:           ## ramp past a model's ceiling: make loadtest MODEL=gpt-4o-mini MAX_RPS=150 DURATION=3m
	docker run --rm -i --network mercor_default \
	  -e MODEL=$(or $(MODEL),gpt-4o-mini) -e MAX_RPS=$(or $(MAX_RPS),150) -e DURATION=$(or $(DURATION),3m) -e HOLD=$(or $(HOLD),30s) \
	  -e CHARS=$(or $(CHARS),300) -e OUT_TOKENS=$(or $(OUT_TOKENS),75) -e TIMEOUT_MS=$(or $(TIMEOUT_MS),5000) \
	  grafana/k6:latest run --summary-trend-stats="p(50),p(95),p(99),max" - < loadtest/ramp.js

loadtest-quick:     ## ~30s total: 20s ramp to MAX_RPS (default 120) + 10s hold
	$(MAKE) loadtest DURATION=20s HOLD=10s MAX_RPS=$(or $(MAX_RPS),120)

# ---- scenario load tests (results also saved to loadtest/results/) ----
K6 = docker run --rm -i --network mercor_default -v $(CURDIR)/loadtest:/scripts grafana/k6:latest run --quiet
LT_ARGS = -e MODEL=$(or $(MODEL),gpt-4o-mini) -e RATE=$(or $(RATE),80) -e DURATION=$(or $(DURATION),20s)

lt-1-baseline:      ## one model, everyone P1 with the same 5s timeout
	@mkdir -p loadtest/results
	@$(K6) -e MODE=baseline $(LT_ARGS) /scripts/priority-timeouts.js

lt-2-timeouts:      ## same traffic, same priority, timeouts differ by class (5s/15s/30s)
	@mkdir -p loadtest/results
	@$(K6) -e MODE=timeouts $(LT_ARGS) /scripts/priority-timeouts.js

lt-3-priority:      ## same traffic, P0/5s, P1/15s, P2/30s
	@mkdir -p loadtest/results
	@$(K6) -e MODE=priority $(LT_ARGS) /scripts/priority-timeouts.js

lt-compare:         ## run tests 1-3 back to back and print the three result tables
	@$(MAKE) --no-print-directory lt-1-baseline && sleep 3
	@$(MAKE) --no-print-directory lt-2-timeouts && sleep 3
	@$(MAKE) --no-print-directory lt-3-priority
	@cat loadtest/results/baseline.txt loadtest/results/timeouts.txt loadtest/results/priority.txt

lt-4-all-models:    ## every model at ~1.5x capacity at once (default 15s)
	@mkdir -p loadtest/results
	@$(K6) -e DURATION=$(or $(DURATION),15s) /scripts/all-models.js

lt-5-batch:         ## batch alone: make lt-5-batch ITEMS=1000 MODELS=gpt-4o-mini
	@python3 loadtest/batch.py --items $(or $(ITEMS),1000) --models $(or $(MODELS),gpt-4o-mini)

lt-6-batch-isolation: ## big batch + test 3 (sync) on the same model at once; compare with lt-3 alone
	@mkdir -p loadtest/results
	@python3 loadtest/batch.py --items $(or $(ITEMS),3000) --models gpt-4o-mini > loadtest/results/batch-isolation-batch.txt 2>&1 & \
	sleep 8; \
	$(K6) -e MODE=priority -e TAG=priority-with-batch $(LT_ARGS) /scripts/priority-timeouts.js; \
	echo "waiting for the batch to finish..."; wait; \
	grep -A3 "=== BATCH" loadtest/results/batch-isolation-batch.txt; \
	echo; echo "--- sync test 3 WITHOUT batch (from make lt-3-priority) ---"; cat loadtest/results/priority.txt 2>/dev/null || echo "(run make lt-3-priority first)"
