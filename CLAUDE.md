# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A portfolio-grade **event-driven microservices payment orchestration platform** (Python 3.12 / FastAPI) demonstrating Principal Architect-level patterns: Saga, Transactional Outbox, CQRS, distributed Circuit Breaker, idempotency, multi-tenancy. It routes payments across Stripe/Adyen/Braintree, targets 1M transactions/day, and ships an AI Ops service (LangGraph + RAG + GPT-4o) for incident analysis.

**Read `docs/architecture/ARCHITECTURE_REVIEW.md` first when doing anything non-trivial here.** It's a CTO-level gap analysis (score 6.2/10) listing 20+ concrete production-blocking issues (mTLS not deployed, card fingerprint PCI violation, Kafka bootstrap hardcoded, saga has no timeout, Debezium SPOF, no WAF, etc.) with a phased roadmap to close them. Work in this repo is generally *implementing fixes from that roadmap* — check it before assuming something is "done" just because a file with the right name exists. The current uncommitted changes (jwt_validator.py, payment_saga.py, kafka_consumer.py, token_revocation.py, istio/, karpenter/, waf.tf, etc.) are Phase 1/2 fixes from that review in progress.

## Commands

There is no root Makefile, pytest.ini, pyproject.toml, or `.env.example` in the repo despite the README referencing one — don't assume they exist; check first.

**Local stack:**
```bash
docker compose -f infrastructure/docker/docker-compose.yml up -d
docker compose -f infrastructure/docker/docker-compose.yml ps
```

**Tests** — run from the repo root, not per-service. Test files under `tests/unit/`, `tests/integration/`, `tests/contract/` manually `sys.path.insert` the relevant `services/<name>` dir (see e.g. `tests/unit/test_gateway_router.py`), so imports resolve as `from app.gateway.router import ...`. (Note: `.github/workflows/ci.yml` runs tests as `cd services/<service> && pytest tests/unit/`, but no service currently has its own `tests/` directory — the working pattern today is root-level `tests/`.)
```bash
# all unit tests
python -m pytest tests/unit/ -v

# single test
python -m pytest tests/unit/test_gateway_router.py::TestGatewayRouter::test_selects_highest_scored_gateway -v

# integration tests need real Postgres/Redis/Kafka (see ci.yml for the exact env vars / service containers)
python -m pytest tests/integration/ -v --tb=long

# load / chaos
python -m pytest tests/load/locustfile.py   # actually run via `locust -f tests/load/locustfile.py`
python -m pytest tests/chaos/chaos_tests.py
```
Install a given service's deps before testing it: `pip install -r services/<service>/requirements.txt`.

**Lint / type-check** (no committed ruff/mypy config, so defaults apply):
```bash
ruff check services/
ruff format --check services/
mypy services/<service>/app --ignore-missing-imports --strict
```

**Terraform / Helm** (AWS deploy):
```bash
cd infrastructure/terraform && terraform init
terraform workspace new staging && terraform apply -var-file=environments/staging/terraform.tfvars
helm upgrade --install payment-platform ./infrastructure/helm/payment-platform -n payment-platform --create-namespace --values infrastructure/helm/payment-platform/values-staging.yaml
```

## Architecture

**8 services under `services/`**, each a standalone FastAPI app with its own `Dockerfile` + `requirements.txt`:

| Service | Port | Owns |
|---|---|---|
| `api-gateway` | 8000 | Auth (JWT/API key), rate limiting, routing to other services |
| `payment-service` | 8001 | Core orchestration — Saga, Outbox, CQRS, gateway routing/circuit breaker |
| `merchant-service` | 8002 | Multi-tenant merchant management |
| `settlement-service` | 8003 | Fund disbursement, Kafka consumer, batch processing |
| `reconciliation-service` | 8004 | Ledger discrepancy detection |
| `notification-service` | 8005 | Webhook/email/SMS with retry + DLQ |
| `audit-service` | 8006 | Append-only immutable audit trail |
| `ai-ops-service` | 8007 | LangGraph agent, RAG over runbooks, GPT-4o incident analysis |

`services/shared/` holds cross-service code imported by the others: `events/` (Kafka event schemas), `kafka/` (base consumer, schema registry client, trace propagation), `middleware/` (tenant context via `ContextVar`, idempotency, rate limiter, API versioning), `cache/` (Redis-with-fallback), `feature_flags/`, `models/base.py`.

**Payment flow**: request hits `api-gateway` → JWT validated + tenant/merchant context extracted → proxied to `payment-service` → `PaymentSagaOrchestrator` (`app/saga/payment_saga.py`) drives the distributed transaction: idempotency check (Redis SETNX + DB unique constraint) → fraud check → gateway selection (`app/gateway/router.py`, scored by cached acceptance-rate/cost per gateway) → call gateway adapter (`app/gateway/adapters.py`) behind a Redis-backed distributed circuit breaker (`app/gateway/circuit_breaker.py`) → write payment + `OutboxEvent` in one DB transaction → Debezium CDC ships outbox rows to Kafka → `settlement-service`/`notification-service`/`audit-service`/`ai-ops-service` consume independently.

**Multi-tenancy**: `TenantMiddleware` (`services/shared/middleware/tenant.py`) pulls `tenant_id`/`merchant_id` out of the JWT and stores them in a `ContextVar` for the life of the request; downstream code reads tenant context this way rather than threading it through function signatures. Tenant isolation currently relies on the gateway trusting these headers — cross-service enforcement (Istio mTLS/AuthorizationPolicy) is one of the in-progress fixes tracked in the architecture review.

**Data layer**: PostgreSQL/Aurora (source of truth, Outbox pattern, RLS for tenant isolation), Redis/ElastiCache (idempotency, circuit breaker state, rate limiting — all currently a single point of failure per Finding 4.2/5.2 in the review), Kafka/MSK (event backbone, Debezium CDC source is Postgres logical replication).

**Infra layout**: `infrastructure/terraform` = AWS IaC, `infrastructure/kubernetes` = raw manifests (deployments, cronjobs, istio, karpenter), `infrastructure/helm` = production Helm chart, `infrastructure/docker/docker-compose.yml` = local dev stack. `observability/` holds Prometheus rules and Grafana/Jaeger config.

## Known repo quirks

- Every `services/<name>/` directory contains an empty, literal directory named `{app` (e.g. `services/payment-service/{app/models}`) — leftover from an unexpanded shell brace pattern (`mkdir app/{models,services,...}` run without proper expansion). These are 0-byte junk, not real code; ignore them and don't create files inside them.
