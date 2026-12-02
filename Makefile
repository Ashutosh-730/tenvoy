SHELL := /bin/bash
.PHONY: up down logs ps fmt lint vuln test simulate check

COMPOSE ?= docker compose
TEST_DB_ADMIN_URL ?= postgres://tenvoy:tenvoy@localhost:5432/postgres?sslmode=disable
TEST_DB_URL ?= postgres://tenvoy:tenvoy@localhost:5432/tenvoy_test?sslmode=disable
TEST_AMQP_URL ?= amqp://guest:guest@localhost:5672/

up:
	$(COMPOSE) up -d --build --wait

down:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

ps:
	$(COMPOSE) ps

fmt:
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi
	@echo "gofmt OK"

lint:
	@if command -v golangci-lint >/dev/null 2>&1; then \
		golangci-lint run ./...; \
	else \
		docker run --rm -v "$$(pwd)":/app -w /app \
			-v "$$(go env GOMODCACHE)":/go/pkg/mod \
			golangci/golangci-lint:latest golangci-lint run ./...; \
	fi

vuln:
	@if command -v govulncheck >/dev/null 2>&1; then \
		govulncheck ./...; \
	else \
		go run golang.org/x/vuln/cmd/govulncheck@latest ./...; \
	fi

test:
	$(COMPOSE) up -d --wait postgres rabbitmq
	go test -race -v ./internal/...
	TEST_DB_ADMIN_URL="$(TEST_DB_ADMIN_URL)" \
	TEST_DB_URL="$(TEST_DB_URL)" \
	TEST_AMQP_URL="$(TEST_AMQP_URL)" \
	go test -race -v -tags=integration ./tests/...

simulate:
	./scripts/simulate.sh simulation_report.log

check: fmt lint vuln test
	@echo "All quality gates passed!"
