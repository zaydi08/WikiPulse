# WikiPulse — run `make help` to see targets.
SHELL := /bin/bash
-include .env
export

.PHONY: help build run record test cover lint fmt clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-10s\033[0m %s\n",$$1,$$2}'

build: ## Compile the ingester to bin/ingester
	go build -o bin/ingester ./cmd/ingester

run: build ## Print live English Wikipedia edits (Ctrl+C to stop)
	./bin/ingester

record: build ## Record N raw events (default 3000) to data/recording.jsonl.gz
	@mkdir -p data
	./bin/ingester -quiet -checkpoint "" -record data/recording.jsonl.gz -max $${N:-3000}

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
