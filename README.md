<div align="center">

# 🏦 Fintech Payment Orchestration Platform

**Event-driven payment orchestration platform** — Saga, Transactional Outbox, CQRS, and a distributed circuit breaker — built and hardened the way a Principal Engineer actually works: design it, review it like a skeptic, fix what the review finds, prove the fix with tests.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-blue.svg)](https://www.python.org/downloads/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.111-green.svg)](https://fastapi.tiangolo.com)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-1.29-blue.svg)](https://kubernetes.io)
[![Terraform](https://img.shields.io/badge/Terraform-1.7-purple.svg)](https://terraform.io)

[Architecture](#-architecture) · [How this was engineered](#-how-this-was-actually-engineered) · [Services](#-services) · [Quick Start](#-quick-start) · [AI Ops](#-ai-operations)

</div>

---

## 🎯 What this is

A **payment orchestration platform** — the kind of system that sits between a merchant's checkout and card networks like Stripe/Adyen, deciding which gateway to route a payment through, handling partial failures safely, and keeping money-movement auditable. It implements the distributed-systems patterns a real payment platform needs: Saga orchestration with compensating transactions, Transactional Outbox, CQRS, a Redis-backed distributed Circuit Breaker with automatic gateway fallback, per-merchant-tier bulkhead isolation, and idempotency.

**This isn't presented as a finished, production-ready system** — it's a working system that was built, audited against production standards by its own author, and fixed. Twice. That process is the actual point, and it's documented in full rather than summarized away:

1. **Built** the initial architecture: 8 services, a Kafka event backbone, Terraform/Kubernetes infrastructure.
2. **Self-authored a CTO-level architecture review** ([`docs/architecture/ARCHITECTURE_REVIEW.md`](docs/architecture/ARCHITECTURE_REVIEW.md)) — scored the system 6.2/10, identified 20+ concrete production-blocking gaps (mTLS documented but never enforced, a PCI DSS violation in how card fingerprints were hashed, a saga whose gateway-calling steps were literally `NotImplementedError` stubs, no WAF), and wrote a phased fix roadmap with severity ratings.
3. **Closed the roadmap's remaining gaps** and wired the payment saga end-to-end — it went from unimplemented stubs to actually calling gateway adapters, writing transactional outbox events, and passing a real test suite.
4. **Ran a second, independent principal-level code review of that fix pass** — and it caught 10 more real bugs before they shipped: a failure path that silently rolled back its own audit trail (a declined payment would leave zero database record), an event-type rename that would have silently broken merchant webhook delivery, a per-tier database bulkhead that read a claim no upstream service actually populated. All ten were fixed and covered by new tests before the fix was pushed.

The git history and both review documents are real, unedited, and linked below — you can read exactly what was found and how it was fixed, not just a polished end state.

> **If you're evaluating this for a Principal/Staff Engineer or Solution Architect role**: the code is one signal. The more useful one is [`ARCHITECTURE_REVIEW.md`](docs/architecture/ARCHITECTURE_REVIEW.md) and the commit history — the judgment calls in there (what's a genuine production blocker vs. a nice-to-have, what tradeoff a given fix makes, what got deliberately left out of scope and why) are what the role actually tests for.

---

## 🏗️ Architecture

```mermaid
graph TB
    subgraph "External"
        MC[Merchant Clients]
        GW1[Stripe]
        GW2[Adyen]
    end

    subgraph "Platform"
        APIGW[API Gateway<br/>Auth · Rate Limit · Route]
        PS[Payment Service<br/>Saga Orchestrator]
        MS[Merchant Service]
        SS[Settlement Service]
        RS[Reconciliation Service]
        NS[Notification Service]
        AS[Audit Service]
        AI[AI Ops Service<br/>LangGraph + RAG]
    end

    subgraph "Data"
        PG[(PostgreSQL<br/>Aurora)]
        RD[(Redis<br/>ElastiCache)]
        KF[Kafka<br/>MSK]
    end

    MC --> APIGW --> PS
    PS --> GW1 & GW2
    PS --> KF --> SS & NS & AS & AI
    PS & MS --> PG & RD
```

**Key Architecture Decisions** (full tradeoff reasoning in the linked ADRs — not just the choice, but what was rejected and why):

| Decision | Choice | Why |
|----------|--------|-----|
| Architecture | Event-Driven Microservices | Independent scaling, PCI scope reduction, fault isolation |
| Database | PostgreSQL (Aurora) | ACID for financial data, JSONB flexibility for evolving metadata |
| Messaging | Kafka (MSK) | Long retention + replay, multiple independent consumers per topic |
| Cache | Redis (ElastiCache) | Atomic `SET NX` for idempotency, distributed circuit-breaker state |
| Container | Kubernetes (EKS) | Kafka-lag-driven autoscaling, PDB guarantees, service mesh mTLS |

Full justification in [Architecture Decision Records →](docs/architecture/ADR/)

---

## 🔍 How this was actually engineered

This is the section worth reading closely if you're deciding whether to interview the author.

**Phase 1 — build.** Eight services, an event-driven backbone, infrastructure-as-code. Individually well-written code, but — as is common when a system is built service-by-service without a final integration pass — several pieces that looked complete didn't actually connect: the payment saga's gateway-calling methods raised `NotImplementedError`, the API route that constructed the saga passed it the wrong arguments, a database column was named `metadata` (which silently breaks SQLAlchemy's ORM), and a domain event's outbox write path was never actually called.

**Phase 2 — self-review.** Rather than assume the system worked because the files existed, it was reviewed against production standards across nine pillars (scalability, security, reliability, availability, DR, observability, AI integration, cloud architecture, maintainability) and scored 6.2/10 with a prioritized, severity-ranked fix list. That review is [`docs/architecture/ARCHITECTURE_REVIEW.md`](docs/architecture/ARCHITECTURE_REVIEW.md) — unedited, including the findings that are unflattering.

**Phase 3 — fix and wire.** The saga was wired end-to-end against real gateway adapter interfaces, the Transactional Outbox was connected so events actually get written, a per-merchant-tier connection-pool bulkhead was added, a schema-registry validation gate was added to the outbox writer, and the AI Ops service got real cost controls (model selection by query complexity, a Redis-backed daily token budget) and a real document-ingestion pipeline instead of four hardcoded strings.

**Phase 4 — review the fix.** A second, independent pass — explicitly run at "senior/principal" review depth — was applied to Phase 3's own changes. It found 10 more real defects, including two severe ones: the failure path's `_fail_payment()` never committed, so a declined or fraud-rejected payment's audit record was silently rolled back along with everything else; and an event-type rename made for schema-validation purposes was about to ship in a way that would have silently broken every merchant webhook. Both were root-caused and fixed, along with 8 other findings, each backed by a new regression test.

If you want to verify any of this yourself rather than take it on faith: `git log`, `tests/unit/` (43 tests), and the two review documents are all in this repo.

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.12+

### Local development (Docker Compose)

```bash
git clone https://github.com/kuldeepstechwork/Fintech-Payment-Orchestration-Platform.git
cd Fintech-Payment-Orchestration-Platform

# Start the local stack — Postgres, Redis, Kafka, Qdrant, all 8 services
docker compose -f infrastructure/docker/docker-compose.yml up -d
docker compose -f infrastructure/docker/docker-compose.yml ps
```

> **Current state, honestly**: the local stack builds and starts, and `payment-service`'s saga is fully wired end-to-end (see the exact scenarios exercised in [`tests/unit/test_payment_saga.py`](tests/unit/test_payment_saga.py) — happy path, card decline, fraud rejection, gateway-circuit-breaker fallback, capture-failure compensation). A couple of dev-convenience pieces that would make a from-scratch clone friendlier — a `.env.example`, a local JWT-minting script — haven't been built yet; see `ARCHITECTURE_REVIEW.md` for the tracked list of what's genuinely open versus what's done.

### Running the tests

```bash
# from the repo root — see CLAUDE.md for why tests run this way, not per-service
python -m pytest tests/unit/ -v
```

### AWS deployment (Terraform)

```bash
cd infrastructure/terraform
terraform init
terraform workspace new staging
terraform apply -var-file=environments/staging/terraform.tfvars

helm upgrade --install payment-platform ./infrastructure/helm/payment-platform \
  --namespace payment-platform --create-namespace \
  --values infrastructure/helm/payment-platform/values-staging.yaml
```

The Terraform covers EKS, Aurora, MSK, ElastiCache, WAF, AWS Config, and cross-region DR for Kafka/Redis — written and reviewed, not deployed against a live AWS account as part of this project.

---

## 📦 Services

| Service | Port | Responsibility | Key Patterns |
|---------|------|----------------|-------------|
| [API Gateway](services/api-gateway/) | 8000 | Auth, rate limiting, routing | JWT auth + revocation, Redis rate limiter |
| [Payment Service](services/payment-service/) | 8001 | Payment orchestration | Saga, Outbox, CQRS, Circuit Breaker, bulkhead — the most deeply verified service in this repo |
| [Merchant Service](services/merchant-service/) | 8002 | Merchant management | Multi-tenancy, API key management |
| [Settlement Service](services/settlement-service/) | 8003 | Fund disbursement | Kafka consumer with DLQ + poison-pill handling |
| [Reconciliation Service](services/reconciliation-service/) | 8004 | Ledger balancing | Discrepancy detection |
| [Notification Service](services/notification-service/) | 8005 | Webhook/email/SMS | Retry, DLQ, HMAC signatures |
| [Audit Service](services/audit-service/) | 8006 | Immutable audit trail | Append-only, 7-year retention |
| [AI Ops Service](services/ai-ops-service/) | 8007 | AI-powered operations | LangGraph, RAG over this repo's own docs, cost-controlled GPT-4o/4o-mini |

---

## 🤖 AI Operations

The AI Ops Service uses **LangGraph** for stateful agent workflows, **RAG** over this repository's own documentation (ADRs, the architecture review, runbooks — real content, re-indexed by content hash on change, not a hardcoded seed set), and **GPT-4o-mini/GPT-4o** for reasoning, with a Redis-backed daily token budget so a runaway loop can't produce a runaway OpenAI bill.

```bash
curl -X POST http://localhost:8007/v1/ai-ops/analyze \
  -H "Content-Type: application/json" \
  -d '{"query": "Why is payment service P99 latency spiking? Started 20 minutes ago."}'
```

Illustrative response shape (not a captured real incident — this repo has no production traffic to generate one):
```json
{
  "analysis": "[SUMMARY] Payment service P99 latency increased from 95ms to 450ms.\n[ROOT CAUSE] Stripe gateway experiencing degradation; circuit breaker opened after 5 failures; traffic routed to Adyen fallback.\n[CONFIDENCE] High — Stripe status page confirms an ongoing incident.\n[REMEDIATION] Monitor Stripe status page; alert resolves once Stripe P99 < 200ms for 3 consecutive minutes.",
  "session_id": "..."
}
```

**Capabilities:** log analysis via semantic search, Prometheus metric querying with anomaly detection, distributed trace lookup, RAG over runbooks/ADRs/the architecture review itself, and model-tier selection (cheap model for routine queries, GPT-4o reserved for actual incident RCA).

---

## 📊 Observability

Prometheus alert rules are real PromQL, not placeholders — SLO burn-rate alerts (`observability/prometheus/rules/slo-alerts.yml`) and business-metric alerts like authorization-rate decline and revenue-velocity anomaly (`business-alerts.yml`). OpenTelemetry instrumentation is wired into every FastAPI service. One Grafana dashboard ships in `observability/grafana/dashboards/`; a Jaeger deployment for trace visualization is designed (see `docs/reliability/design.md`) but not yet checked in.

---

## 🏆 Design Patterns Implemented

| Pattern | Implementation | Location |
|---------|---------------|----------|
| **Saga (Orchestrator)** | `PaymentSagaOrchestrator` drives the distributed transaction with compensation on failure | [payment-service/saga/](services/payment-service/app/saga/) |
| **Transactional Outbox** | `OutboxEvent` written in the same DB transaction as the payment row | [payment-service/models/](services/payment-service/app/models/) |
| **CQRS** | POST creates a payment (command), GET reads (query) — separate code paths | [payment-service/routes/](services/payment-service/app/routes/) |
| **Circuit Breaker** | Redis-backed, distributed across pods, with one automatic gateway-fallback retry | [payment-service/gateway/](services/payment-service/app/gateway/) |
| **Bulkhead** | Per-merchant-tier DB connection pools so one tier can't starve another | [payment-service/database.py](services/payment-service/app/database.py) |
| **Idempotency** | Redis `SET NX` fast path + DB unique constraint as the durable backstop | [payment-service/routes/payments.py](services/payment-service/app/routes/payments.py) |
| **Domain Events (not full Event Sourcing)** | State changes publish Kafka events for other services to react to — Postgres, not the event log, remains the source of truth | [shared/events/](services/shared/events/) |
| **DDD Aggregate** | `PaymentAggregate` enforces the payment state machine | [payment-service/models/payment.py](services/payment-service/app/models/payment.py) |
| **Dead Letter Queue** | Failed Kafka messages routed to DLQ topics with a retry counter, not an infinite retry loop | [settlement-service/](services/settlement-service/app/consumers/) |

---

## 📁 Project Structure

```
fintech-payment-orchestration-platform/
├── services/                    # 8 microservices, each its own FastAPI app
│   ├── api-gateway/             # Auth, rate limiting, routing
│   ├── payment-service/         # Core payment orchestration — the saga lives here
│   ├── merchant-service/        # Multi-tenant merchant management
│   ├── settlement-service/      # Fund disbursement
│   ├── reconciliation-service/  # Ledger balancing
│   ├── notification-service/    # Webhooks + email + SMS
│   ├── audit-service/           # Immutable audit trail
│   ├── ai-ops-service/          # LangGraph AI operations agent
│   └── shared/                  # Reference implementations — see CLAUDE.md for why
│                                 # no service actually imports this package
├── infrastructure/
│   ├── docker/                  # Docker Compose for local dev
│   ├── kubernetes/              # K8s manifests (deploy, istio, karpenter, cronjobs)
│   ├── helm/                    # Helm chart for production
│   └── terraform/               # AWS infrastructure as code
├── observability/                # Prometheus alert rules, one Grafana dashboard
├── tests/
│   ├── unit/                    # 43 passing tests — the verified baseline
│   ├── integration/             # Written; needs real Postgres/Redis/Kafka to run
│   ├── contract/                # Pact consumer contracts
│   ├── load/                    # Locust scripts
│   └── chaos/                   # Chaos Toolkit scenarios
├── .github/workflows/           # CI/CD pipeline definitions
└── docs/
    ├── architecture/            # HLD, LLD, ADRs — and ARCHITECTURE_REVIEW.md
    └── business/ / database/ / security/ / scalability/ / reliability/ / cost/
```

---

## 🎓 Architecture Deep Dives

| Topic | Document |
|-------|----------|
| **The self-review that drove most of this work** | [ARCHITECTURE_REVIEW.md](docs/architecture/ARCHITECTURE_REVIEW.md) |
| Why microservices? | [ADR-001](docs/architecture/ADR/ADR-001-microservices.md) |
| Why Kafka over SQS? | [ADR-002](docs/architecture/ADR/ADR-002-kafka.md) |
| Why Redis? | [ADR-003](docs/architecture/ADR/ADR-003-redis.md) |
| Why PostgreSQL? | [ADR-004](docs/architecture/ADR/ADR-004-postgresql.md) |
| Why FastAPI? | [ADR-005](docs/architecture/ADR/ADR-005-fastapi.md) |
| Why Kubernetes? | [ADR-006](docs/architecture/ADR/ADR-006-kubernetes.md) |
| Full HLD | [HLD.md](docs/architecture/HLD.md) |
| Database design | [design.md](docs/database/design.md) |
| Scalability analysis | [design.md](docs/scalability/design.md) |
| Security & PCI DSS scope reduction | [design.md](docs/security/design.md) |
| Cost model | [optimization.md](docs/cost/optimization.md) |

---

## 🔧 Technology Stack

| Layer | Technology |
|-------|-----------|
| **Language** | Python 3.12 |
| **API Framework** | FastAPI 0.111 |
| **Database** | PostgreSQL (Aurora-compatible) 16 |
| **Cache** | Redis 7 |
| **Messaging** | Apache Kafka (MSK) 3.6 |
| **Container Orchestration** | Kubernetes 1.29, Terraform 1.7 for provisioning |
| **Service Mesh** | Istio (mTLS manifests written — see `infrastructure/kubernetes/istio/`) |
| **Monitoring** | Prometheus + Grafana |
| **Tracing** | OpenTelemetry |
| **CI/CD** | GitHub Actions |
| **AI Agent** | LangGraph + OpenAI (GPT-4o / GPT-4o-mini) |
| **Vector Store** | Qdrant |

---

## 📄 License

MIT License — see [LICENSE](LICENSE)

---

<div align="center">

**Every claim in this README is something you can verify in the code, the tests, or the review docs — that's deliberate.**

[Read the self-review](docs/architecture/ARCHITECTURE_REVIEW.md) · [Read the ADRs](docs/architecture/ADR/) · [Explore AI Ops](services/ai-ops-service/)

</div>
