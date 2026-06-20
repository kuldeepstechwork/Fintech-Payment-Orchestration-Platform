# ADR-002: Apache Kafka for Event Streaming

**Status**: Accepted  
**Date**: 2024-01-15  
**Deciders**: Principal Architect, Staff Engineer

---

## Context

Services need to communicate asynchronously. We evaluated:

1. **Direct HTTP calls** — synchronous service-to-service
2. **RabbitMQ** — traditional message broker
3. **AWS SQS/SNS** — managed queue/pub-sub
4. **Apache Kafka** — distributed event streaming platform

---

## Decision

**Apache Kafka** (MSK on AWS) for all asynchronous inter-service communication.

---

## Rationale

### The Fundamental Problem: Payments Need an Audit Log

A payment goes through states: INITIATED → AUTHORIZED → CAPTURED → SETTLED. Every state transition is an immutable fact. We need:

1. **Replay**: If the Settlement service is down for 4 hours, it must replay and catch up.
2. **Multiple consumers**: Payment events are consumed by Audit, Notification, Reconciliation, and AI-Ops simultaneously — with independent progress.
3. **Order guarantees**: All events for a single payment must be ordered. Kafka's per-partition ordering guarantees this with payment_id as the partition key.
4. **Durability**: Payment events must survive consumer failures. Kafka's log retention means events aren't lost when a consumer dies.

### Why NOT RabbitMQ

RabbitMQ uses a push model — when a message is acknowledged, it's gone. This creates problems:

- **No replay**: If a new Audit Service needs historical events, RabbitMQ can't provide them.
- **Single consumer per queue**: Fan-out requires copying messages to multiple queues — operational overhead.
- **At-rest retention**: RabbitMQ isn't designed for event storage; messages are transient.

For an audit-critical system, "messages are transient" is a non-starter.

### Why NOT SQS/SNS

SQS has a 14-day retention ceiling. Payment audit requirements demand 7-year retention. SQS's FIFO queues cap at 300 TPS per queue. Our burst requirement is 5,000 TPS.

### Kafka Advantages

| Property | Kafka | RabbitMQ | SQS |
|----------|-------|----------|-----|
| Message retention | Configurable (years) | Until consumed | 14 days max |
| Throughput | Millions/sec | ~50k/sec | 300 TPS (FIFO) |
| Consumer groups | Native, independent | Competing consumers | Competing consumers |
| Replay | Native | No | No |
| Ordering | Per-partition | Per-queue (limited) | FIFO queues only |
| Exactly-once | Yes (with transactions) | No | No |

### Outbox Pattern Integration

Kafka pairs naturally with the Transactional Outbox pattern:
1. Payment Service writes to DB + outbox table atomically
2. Debezium CDC reads the outbox table
3. Events are published to Kafka exactly once

This eliminates the dual-write problem — we never write to DB and Kafka in two separate operations.

---

## Consequences

### Positive
- Native replay for catch-up and replay-to-fix scenarios
- Multiple independent consumer groups with separate offsets
- High throughput at low latency
- Pairs perfectly with Debezium for CDC/Outbox pattern
- 7-year event retention for compliance

### Negative
- Kafka cluster operational complexity (ZooKeeper historically, now KRaft)
- Message ordering only within partition — cross-partition ordering requires application-level coordination
- At-least-once delivery requires idempotent consumers

### Mitigations
- Use AWS MSK (managed Kafka) — eliminates cluster management
- Use payment_id as partition key — all events for a payment land on the same partition
- All consumers implement idempotent processing with Redis-based deduplication
