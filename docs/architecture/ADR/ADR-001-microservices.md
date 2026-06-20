# ADR-001: Microservices Architecture

**Status**: Accepted  
**Date**: 2024-01-15  
**Deciders**: Principal Architect, VP Engineering, CTO

---

## Context

The payment orchestration platform must serve 10,000+ merchants with different routing configurations, compliance requirements (some are EU-only, some US-only), and settlement cycles. We evaluated three architectural styles:

1. **Modular Monolith** — single deployable, internal module boundaries
2. **Service-Oriented Architecture (SOA)** — coarse-grained services sharing a database
3. **Microservices** — fine-grained services with independent data stores

---

## Decision

We will build a **microservices architecture** with 8 bounded contexts, each owning its data store and communicating via events (Kafka) and synchronous APIs (gRPC/REST).

---

## Rationale

### Why NOT a Monolith

A monolith *sounds* simpler, but for payments it creates dangerous coupling:

- **Deployment coupling**: A bug in the notification service requires redeploying the entire payment processing engine — introducing risk exactly where you can least afford it.
- **Scaling coupling**: The Settlement service runs one batch job per night. The Payment service needs 1,000 TPS. Coupling them means scaling settlement infrastructure to payment throughput.
- **Team coupling**: With multiple squads (payments, merchant, ops), a monolith becomes a merge conflict battlefield.

The "monolith-first" heuristic applies when you don't know your domain. We know the domain — payments is a well-understood bounded context.

### Why Microservices Win Here

**Independent scaling**: Payment Service scales to 200 pods under Black Friday load. Audit Service stays at 3 pods. In a monolith, we'd scale everything.

**Fault isolation**: A bug in Reconciliation Service that causes OOM does not bring down Payment Service. With the Bulkhead pattern, faults stay local.

**Independent deployment**: 50 deploys per day is achievable when each service owns its pipeline. Zero-downtime payment gateway migrations are possible.

**Compliance boundary**: PCI DSS scope is limited to services that touch cardholder data. By isolating the Payment Service, we limit PCI scope and reduce audit cost by ~60%.

**Technology heterogeneity**: The AI Ops service benefits from Python's ML ecosystem. A future risk scoring service might use a JVM language for latency. Microservices allow this.

---

## Consequences

### Positive
- Independent scaling per service
- Fault isolation prevents cascade failures
- Clear PCI DSS scope reduction
- Team autonomy per bounded context

### Negative
- Distributed system complexity (network partitions, partial failures)
- Eventual consistency between services requires careful design
- Operational overhead: 8 services × (logs + metrics + traces + deployments)
- Service discovery, load balancing, and circuit breaking required

### Mitigations
- Service mesh (Istio) handles mTLS, circuit breaking, and observability cross-cutting concerns
- Standardized service template reduces per-service boilerplate
- Platform team owns shared infrastructure; product teams own business logic
