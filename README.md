<div align="center">

# 🏦 Fintech Payment Orchestration Platform

**Enterprise-grade payment orchestration system** — built to the standards of Stripe, Adyen, and Braintree.

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-blue.svg)](https://www.python.org/downloads/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.111-green.svg)](https://fastapi.tiangolo.com)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-1.29-blue.svg)](https://kubernetes.io)
[![Terraform](https://img.shields.io/badge/Terraform-1.7-purple.svg)](https://terraform.io)
[![AWS](https://img.shields.io/badge/AWS-EKS%20|%20Aurora%20|%20MSK-orange.svg)](https://aws.amazon.com)

[![CI](https://github.com/your-username/fintech-payment-orchestration/workflows/CI/badge.svg)](https://github.com/your-username/fintech-payment-orchestration/actions)
[![Coverage](https://codecov.io/gh/your-username/fintech-payment-orchestration/branch/main/graph/badge.svg)](https://codecov.io/gh/your-username/fintech-payment-orchestration)
[![Security](https://img.shields.io/badge/Security-PCI%20DSS%20L1-red.svg)](docs/security/design.md)

[Architecture](#architecture) · [Services](#services) · [Quick Start](#quick-start) · [Documentation](#documentation) · [AI Ops](#ai-operations)

</div>

---

## 🎯 What This Is

A **production-ready payment orchestration platform** that demonstrates Principal Architect-level thinking:

- Routes payments intelligently across multiple gateways (Stripe, Adyen, Braintree)
- Handles **1 million transactions/day** at **99.99% availability**
- Implements every critical distributed systems pattern: Saga, Outbox, CQRS, Circuit Breaker
- Ships with an **AI-powered operations module** for root cause analysis and anomaly detection
- Fully deployable on AWS with Terraform in < 30 minutes

> **For recruiters**: This is not a tutorial project. Every architectural decision is documented with tradeoffs in the [ADR directory](docs/architecture/ADR/). The system demonstrates the depth expected of a Principal Engineer or Solution Architect.

---

## 🏗️ Architecture

```mermaid
graph TB
    subgraph "External"
        MC[Merchant Clients]
        GW1[Stripe]
        GW2[Adyen]
        GW3[Braintree]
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
    PS --> GW1 & GW2 & GW3
    PS --> KF --> SS & NS & AS & AI
    PS & MS --> PG & RD
```

**Key Architecture Decisions:**
| Decision | Choice | Why |
|----------|--------|-----|
| Architecture | Event-Driven Microservices | Independent scaling, PCI scope reduction, fault isolation |
| Database | PostgreSQL (Aurora) | ACID for financial data, JSONB flexibility, 15 read replicas |
| Messaging | Kafka (MSK) | 7-year replay, multiple consumers, 1M+ msg/sec throughput |
| Cache | Redis (ElastiCache) | Atomic SET NX for idempotency, sorted set rate limiting |
| Container | Kubernetes (EKS) | KEDA Kafka-driven scaling, PDB guarantees, Istio mTLS |

Full justification in [Architecture Decision Records →](docs/architecture/ADR/)

---

## 🚀 Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.12+
- AWS CLI (for cloud deployment)

### Local Development (Docker Compose)

```bash
# Clone the repository
git clone https://github.com/your-username/fintech-payment-orchestration
cd fintech-payment-orchestration

# Copy environment template
cp .env.example .env
# Edit .env with your Stripe/Adyen test keys

# Start all services
docker compose -f infrastructure/docker/docker-compose.yml up -d

# Wait for services to be healthy (~2 minutes)
docker compose ps

# Initialize Kafka topics
./scripts/setup-kafka-topics.sh

# Test the API
curl -X POST http://localhost:8000/v1/payments \
  -H "Authorization: Bearer $(./scripts/get-dev-token.sh)" \
  -H "Idempotency-Key: test-$(date +%s)" \
  -H "Content-Type: application/json" \
  -d '{"amount": 10000, "currency": "USD", "card_token": "tok_visa"}'
```

### AWS Deployment (Terraform)

```bash
# Configure AWS credentials
aws configure

# Initialize Terraform
cd infrastructure/terraform
terraform init

# Deploy (staging first!)
terraform workspace new staging
terraform apply -var-file=environments/staging/terraform.tfvars

# Deploy services via Helm
helm upgrade --install payment-platform ./infrastructure/helm/payment-platform \
  --namespace payment-platform \
  --create-namespace \
  --values infrastructure/helm/payment-platform/values-staging.yaml
```

---

## 📦 Services

| Service | Port | Responsibility | Key Patterns |
|---------|------|----------------|-------------|
| [API Gateway](services/api-gateway/) | 8000 | Auth, rate limiting, routing | JWT/API Key auth, Redis rate limiter |
| [Payment Service](services/payment-service/) | 8001 | Payment orchestration | Saga, Outbox, CQRS, Circuit Breaker |
| [Merchant Service](services/merchant-service/) | 8002 | Merchant management | Multi-tenancy, API key management |
| [Settlement Service](services/settlement-service/) | 8003 | Fund disbursement | Kafka consumer, batch processing |
| [Reconciliation Service](services/reconciliation-service/) | 8004 | Ledger balancing | Discrepancy detection |
| [Notification Service](services/notification-service/) | 8005 | Webhook/email/SMS | Retry, DLQ, HMAC signatures |
| [Audit Service](services/audit-service/) | 8006 | Immutable audit trail | Append-only, 7-year retention |
| [AI Ops Service](services/ai-ops-service/) | 8007 | AI-powered operations | LangGraph, RAG, OpenAI |

---

## 🤖 AI Operations

The AI Ops Service uses **LangGraph** for stateful agent workflows, **RAG** over operational runbooks, and **GPT-4o** for reasoning.

```bash
# Ask the AI about a production incident
curl -X POST http://localhost:8007/v1/ai-ops/analyze \
  -H "Content-Type: application/json" \
  -d '{"query": "Why is payment service P99 latency spiking? Started 20 minutes ago."}'
```

Response:
```json
{
  "analysis": "[SUMMARY] Payment service P99 latency increased from 95ms to 450ms at 14:21 UTC.\n[ROOT CAUSE] Stripe gateway experiencing degradation (2.1% error rate, up from 0.15% baseline). Circuit breaker opened after 5 failures. Traffic routing to Adyen fallback.\n[CONFIDENCE] High (87%) — Stripe status page confirms ongoing incident.\n[CUSTOMER IMPACT] ~142 payments took >30s (Stripe timeout). 0 payment failures — all routed to Adyen.\n[REMEDIATION] 1) Monitor Stripe status page. 2) Increase Adyen rate limit temporarily. 3) Alert resolved when Stripe P99 < 200ms for 3 consecutive minutes.",
  "session_id": "inc-2024-001"
}
```

**Capabilities:**
- 🔍 Log analysis with semantic search over production logs
- 📊 Prometheus metric querying with anomaly detection
- 🔗 Distributed trace analysis via Jaeger
- 📚 RAG over runbooks and past incident reports
- 📈 Capacity forecasting using historical trends

---

## 📊 Observability

**Dashboards available at http://localhost:3000 (Grafana, admin/admin)**

| Dashboard | URL | Key Metrics |
|-----------|-----|-------------|
| Payment Service SLA | `/d/payment-service-sla` | P99 latency, error rate, TPS, gateway health |
| Infrastructure | `/d/infrastructure` | CPU, memory, pod count, node utilization |
| Kafka Health | `/d/kafka` | Consumer lag, throughput, partition balance |
| Business Metrics | `/d/business` | Authorization rates, revenue, refund rates |

**Alerts configured for:**
- P99 latency > 200ms (critical)
- Error rate > 0.1% (critical)
- Circuit breaker OPEN (critical)
- Kafka consumer lag > 10,000 (warning)
- Redis memory > 85% (warning)

---

## 🏆 Design Patterns Demonstrated

| Pattern | Implementation | Location |
|---------|---------------|----------|
| **Saga (Orchestrator)** | PaymentSagaOrchestrator drives distributed transaction | [payment-service/saga/](services/payment-service/app/saga/) |
| **Transactional Outbox** | OutboxEvent written in same DB transaction as payment | [payment-service/models/](services/payment-service/app/models/) |
| **CQRS** | POST creates payment (command), GET reads from replica (query) | [payment-service/routes/](services/payment-service/app/routes/) |
| **Circuit Breaker** | Redis-backed distributed circuit breaker for gateways | [payment-service/gateway/](services/payment-service/app/gateway/) |
| **Idempotency** | Redis SET NX + DB unique constraint | [api-gateway/middleware/](services/api-gateway/app/middleware/) |
| **Multi-tenancy** | JWT tenant context + PostgreSQL RLS | [shared/middleware/](services/shared/middleware/) |
| **Event Sourcing** | All state changes published as immutable Kafka events | [shared/events/](services/shared/events/) |
| **DDD Aggregates** | PaymentAggregate enforces state machine | [payment-service/models/](services/payment-service/app/models/) |
| **Dead Letter Queue** | Failed events → DLQ topics with alerting | [notification-service/](services/notification-service/) |

---

## 📁 Project Structure

```
fintech-payment-orchestration-platform/
├── services/                    # Microservices (8 services)
│   ├── api-gateway/             # FastAPI reverse proxy + auth
│   ├── payment-service/         # Core payment orchestration
│   ├── merchant-service/        # Multi-tenant merchant management
│   ├── settlement-service/      # Fund disbursement
│   ├── reconciliation-service/  # Ledger balancing
│   ├── notification-service/    # Webhooks + email + SMS
│   ├── audit-service/           # Immutable audit trail
│   ├── ai-ops-service/          # LangGraph AI operations agent
│   └── shared/                  # Common models, events, middleware
├── infrastructure/
│   ├── docker/                  # Docker Compose for local dev
│   ├── kubernetes/              # K8s manifests (deploy, svc, hpa, pdb)
│   ├── helm/                    # Helm charts for production
│   └── terraform/               # AWS infrastructure as code
├── observability/
│   ├── prometheus/              # Metrics config + alerting rules
│   ├── grafana/                 # Dashboard definitions
│   └── jaeger/                  # Distributed tracing config
├── tests/
│   ├── unit/                    # Unit tests (80%+ coverage)
│   ├── integration/             # Integration tests with real infra
│   ├── contract/                # Pact consumer contracts
│   ├── load/                    # Locust load tests (SLA verification)
│   └── chaos/                   # Chaos Toolkit failure injection
├── .github/workflows/           # GitHub Actions CI/CD
└── docs/
    ├── architecture/            # HLD, LLD, ADRs, Mermaid diagrams
    ├── business/                # Business problem, requirements
    ├── database/                # Schema design, partitioning strategy
    ├── security/                # PCI DSS considerations, threat model
    ├── scalability/             # 1M TPS scaling analysis
    ├── reliability/             # Chaos engineering, DR design
    ├── cost/                    # AWS cost estimates + optimization
    └── portfolio/               # Resume bullets, LinkedIn post
```

---

## 🎓 Architecture Deep Dives

| Topic | Document |
|-------|----------|
| Why microservices? | [ADR-001](docs/architecture/ADR/ADR-001-microservices.md) |
| Why Kafka over SQS? | [ADR-002](docs/architecture/ADR/ADR-002-kafka.md) |
| Why Redis? | [ADR-003](docs/architecture/ADR/ADR-003-redis.md) |
| Why PostgreSQL? | [ADR-004](docs/architecture/ADR/ADR-004-postgresql.md) |
| Why FastAPI? | [ADR-005](docs/architecture/ADR/ADR-005-fastapi.md) |
| Why Kubernetes? | [ADR-006](docs/architecture/ADR/ADR-006-kubernetes.md) |
| Full HLD | [HLD.md](docs/architecture/HLD.md) |
| Database Design | [design.md](docs/database/design.md) |
| Scalability Analysis | [design.md](docs/scalability/design.md) |
| Security & PCI DSS | [design.md](docs/security/design.md) |
| Cost Optimization | [optimization.md](docs/cost/optimization.md) |

---

## 🔧 Technology Stack

| Layer | Technology | Version |
|-------|-----------|---------|
| **Language** | Python | 3.12 |
| **API Framework** | FastAPI | 0.111 |
| **Database** | PostgreSQL (Aurora) | 16.2 |
| **Cache** | Redis (ElastiCache) | 7.1 |
| **Messaging** | Apache Kafka (MSK) | 3.6 |
| **Container Orchestration** | Kubernetes (EKS) | 1.29 |
| **Infrastructure as Code** | Terraform | 1.7 |
| **Cloud** | AWS | — |
| **Service Mesh** | Istio | 1.21 |
| **Monitoring** | Prometheus + Grafana | 2.51 + 10.4 |
| **Tracing** | OpenTelemetry + Jaeger | 1.24 + 1.57 |
| **CI/CD** | GitHub Actions | — |
| **AI Agent** | LangGraph + OpenAI | 0.1.5 + GPT-4o |
| **Vector Store** | Qdrant | 1.9 |

---

## 📄 License

MIT License — see [LICENSE](LICENSE)

---

<div align="center">

**Built with Principal Architect thinking. Every decision has a reason.**

[View Architecture Diagrams](docs/architecture/diagrams/architecture.md) · [Read ADRs](docs/architecture/ADR/) · [Explore AI Ops](services/ai-ops-service/)

</div>
