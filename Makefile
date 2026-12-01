COMPOSE = docker compose -f docker-compose.yml -f docker-compose.workers.yml

.PHONY: compose up down logs ps smoke build

compose:            ## regenerate per-model worker services from models.yaml
	go run ./cmd/gencompose

up: compose         ## build and start the whole stack
	$(COMPOSE) up -d --build

down:               ## stop everything (add -v to also wipe Temporal state: make down ARGS=-v)
	$(COMPOSE) down $(ARGS)

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100 $(SVC)

build:
	go build ./...

smoke:              ## one request per model and priority
	@for m in gpt-4o-mini claude-sonnet llama-70b; do \
	  curl -s -o /dev/null -w "$$m  %{http_code}  %{time_total}s\n" http://localhost:8080/v1/chat/completions \
	    -H 'Content-Type: application/json' -H 'X-Priority: high' -H 'X-Timeout-Ms: 10000' \
	    -d "{\"model\":\"$$m\",\"messages\":[{\"role\":\"user\",\"content\":\"hello from the smoke test\"}]}"; \
	done
