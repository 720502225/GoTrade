GO := $(shell which go 2>/dev/null || echo $$HOME/.local/go/bin/go)
K6 := $(shell which k6 2>/dev/null || echo $$HOME/.local/bin/k6)
COMPOSE := docker compose -f deploy/compose.yaml
# Only bypass proxy for the single child command targeting 127.0.0.1 (never touches your shell env).
LOCAL_ENV := env -u http_proxy -u https_proxy -u all_proxy -u HTTP_PROXY -u HTTPS_PROXY -u ALL_PROXY NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost

.PHONY: infra-up infra-down infra-reset run-api run-mockwebhook test-unit test-integration test-qa test-all bench-all

infra-up:
	$(COMPOSE) up -d --wait

infra-down:
	$(COMPOSE) down

infra-reset:
	$(COMPOSE) down -v
	$(COMPOSE) up -d --wait

run-api:
	$(LOCAL_ENV) $(GO) run ./cmd/gotrade

run-mockwebhook:
	$(LOCAL_ENV) $(GO) run ./cmd/mockwebhook

test-unit:
	$(LOCAL_ENV) $(GO) test -v -race ./internal/...

test-integration:
	$(LOCAL_ENV) $(GO) test -v -race -count=1 -timeout 120s ./tests/integration/...

test-qa:
	$(LOCAL_ENV) $(GO) test -v -race -count=1 -timeout 120s ./tests/qa/...

test-all:
	$(LOCAL_ENV) $(GO) test -race -count=1 -timeout 180s ./internal/... ./tests/integration/... ./tests/qa/...

bench-all:
	K6="$(K6)" GO="$(GO)" bash loadtest/run_benchmarks.sh
