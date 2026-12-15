# WikiPulse — run `make help` to see targets.
SHELL := /bin/bash
-include .env
export

.PHONY: help up down logs ps psql test-integration explain build run record replay process-file test cover lint fmt clean web web-dev k8s-up k8s-down e2e bench bench-api bench-stream

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-10s\033[0m %s\n",$$1,$$2}'

up: ## Start the whole stack in Docker
	docker compose up -d --build
	@echo "WikiPulse:  http://localhost:8080   (API docs: /api/docs, Kafka console: http://localhost:8081)"
	@echo "Monitoring: http://localhost:3000   (Grafana, no login; Prometheus: http://localhost:9090)"

down: ## Stop the stack (keeps data volumes)
	docker compose down

logs: ## Follow ingester, processor, store and api logs
	docker compose logs -f --tail 20 ingester processor store api

ps: ## Show container status
	docker compose ps

psql: ## Open a SQL shell on the WikiPulse database
	docker compose exec postgres psql -U wikipulse -d wikipulse

explain: ## Time the article-history query (median of 25 EXPLAIN ANALYZE runs)
	scripts/explain_bench.sh

web: ## Build the website (needs Node 20+); the API serves web/dist
	cd web && npm ci --no-audit --no-fund && npm run build

web-dev: ## Website with hot reload on :5173 (proxies /api to :8080, so run make up first)
	cd web && npm run dev

build: ## Compile all binaries into bin/
	go build -o bin/ ./cmd/...

run: build ## Print live English Wikipedia edits (Ctrl+C to stop)
	./bin/ingester

record: build ## Record N raw events (default 3000) to data/recording.jsonl.gz
	@mkdir -p data
	./bin/ingester -quiet -checkpoint "" -record data/recording.jsonl.gz -max $${N:-3000}

replay: build ## Replay a recording into Kafka: make replay FILE=... SPEED=0 (0 = max speed)
	./bin/replay -file $${FILE:-testdata/recentchange_sample.jsonl.gz} -speed $${SPEED:-0}

process-file: build ## Run spike detection offline over a recording: make process-file FILE=...
	./bin/processor -file $${FILE:-testdata/recentchange_sample.jsonl.gz} -alerts-out data/alerts.jsonl

test: ## Run unit tests with the race detector
	go test -race -count=1 ./...

test-integration: ## Tests incl. real Postgres + Redis (needs `make up`)
	WIKIPULSE_TEST_PG='postgres://wikipulse:wikipulse@localhost:5432/postgres?sslmode=disable' \
	WIKIPULSE_TEST_REDIS=localhost:6379 go test -race -count=1 ./...

k8s-up: ## Run everything on a local Kubernetes cluster (needs kind + kubectl)
	scripts/k8s_up.sh

k8s-down: ## Remove that local cluster
	kind delete cluster --name wikipulse

e2e: ## End-to-end test: replay real incidents through the whole pipeline (needs make up)
	scripts/e2e.sh

bench: ## Pipeline load test: make bench FILE=data/recording.jsonl.gz COPIES=5 (needs make up)
	scripts/bench_pipeline.sh $${FILE:-testdata/recentchange_sample.jsonl.gz} $${COPIES:-50}

bench-api: ## HTTP load test with k6: make bench-api VUS=50 (needs make up)
	scripts/bench_api.sh $${VUS:-50} 30s

bench-stream: ## Live-stream fan-out test: make bench-stream CLIENTS=1000 FILE=... (needs make up)
	scripts/bench_stream.sh $${CLIENTS:-1000} $${SPEED:-20} $${FILE:-data/recording.jsonl.gz}

cover: ## Test coverage per package
	go test -cover ./...

lint: ## go vet + formatting check
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)

fmt: ## Format all Go code
	gofmt -w .

clean: ## Remove build output and local data (bin/ and data/)
	rm -rf ./bin ./data
