COMPOSE = docker compose -f docker-compose.yml -f docker-compose.workers.yml

.PHONY: compose up deploy down logs ps smoke build loadtest loadtest-quick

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
