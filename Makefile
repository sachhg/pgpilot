BINARY   := pgpilot
CMD      := ./cmd/pgpilot
BIN_DIR  := bin
COMPOSE  := docker compose
BENCH_COMPOSE := docker compose -f bench/docker-compose.bench.yml

# Build metadata stamped into the binary. Override on the command line, e.g.
# `make build VERSION=0.2.0`. The leading "v" of a tag is dropped.
VERSION ?= $(patsubst v%,%,$(shell git describe --tags --always --dirty 2>/dev/null))
ifeq ($(strip $(VERSION)),)
VERSION := dev
endif
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null)
LDFLAGS := -X main.version=$(VERSION) -X main.commit=$(COMMIT)

.DEFAULT_GOAL := help

.PHONY: help build test lint fmt tidy up down bench bench-up bench-down bench-suite smoke itest clean

help: ## Show available targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-10s\033[0m %s\n",$$1,$$2}'

build: ## Compile the pgpilot binary into bin/
	@mkdir -p $(BIN_DIR)
	go build -ldflags "$(LDFLAGS)" -o $(BIN_DIR)/$(BINARY) $(CMD)

test: ## Run all tests with the race detector
	go test -race ./...

lint: ## Run golangci-lint over the module
	golangci-lint run

fmt: ## Format all Go source with gofmt -s
	gofmt -s -w .

tidy: ## Tidy go.mod / go.sum
	go mod tidy

up: ## Bring up the local Postgres primary + replica cluster
	$(COMPOSE) up -d --wait

down: ## Tear the cluster down and delete its volumes
	$(COMPOSE) down -v

bench: ## Run Go benchmarks
	go test -run '^$$' -bench=. -benchmem ./...

bench-up: ## Bring up pgbouncer for the benchmark suite (needs `make up`)
	$(BENCH_COMPOSE) up -d --wait

bench-down: ## Tear down the benchmark pgbouncer
	$(BENCH_COMPOSE) down

bench-suite: ## Run the full benchmark suite (needs `make up` and `make bench-up`)
	./bench/run.sh

smoke: ## Run the cluster smoke test (needs `make up` first)
	go test -tags=integration -count=1 -v ./test/smoke/...

itest: ## Run the integration tests, package-level and end-to-end (needs `make up` first)
	go test -tags=integration -count=1 ./internal/...
	go test -tags=integration -count=1 -v ./test/integration/...

clean: ## Remove build artifacts
	rm -rf $(BIN_DIR)
