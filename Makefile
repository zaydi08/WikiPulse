# WikiPulse — run `make help` to see targets.
SHELL := /bin/bash
-include .env
export

.PHONY: help up down logs ps build run record replay process-file test cover lint fmt clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-10s\033[0m %s\n",$$1,$$2}'

up: ## Start the whole stack in Docker (Redpanda, console, ingester, processor)
	docker compose up -d --build
	@echo "Redpanda console: http://localhost:8081   |   make logs to watch"

down: ## Stop the stack (keeps data volumes)
	docker compose down

logs: ## Follow ingester + processor logs
	docker compose logs -f --tail 20 ingester processor

ps: ## Show container status
	docker compose ps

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

cover: ## Test coverage per package
	go test -cover ./...

lint: ## go vet + formatting check
	go vet ./...
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed on:"; gofmt -l .; exit 1)

fmt: ## Format all Go code
	gofmt -w .

clean: ## Remove build output and local data (bin/ and data/)
	rm -rf ./bin ./data
