# ADR-004: PostgreSQL as Primary Database

**Status**: Accepted  
**Date**: 2024-01-15  
**Deciders**: Principal Architect, Staff Engineer, DBA Lead

---

## Context

Payment data is the most critical data in the system. Requirements:
- ACID transactions (a payment record must never be partially written)
- Complex queries (reconciliation joins across multiple tables)
- JSON flexibility (gateway-specific response payloads)
- Horizontal scaling (read replicas for reporting workloads)
- PCI DSS audit trail (append-only audit logs)

Evaluated: PostgreSQL, MySQL, MongoDB, DynamoDB, CockroachDB.

---

## Decision

**PostgreSQL 16** (Aurora PostgreSQL on AWS) as the primary relational store for all services.

---

## Rationale

### Why Payments Demand ACID

Consider a payment authorization:
1. Debit merchant's available balance
2. Create authorization record
3. Reserve gateway quota
4. Write to outbox for event publishing

All four operations must succeed or fail atomically. MongoDB's multi-document transactions added this in v4.0 but with significant caveats (no cross-shard transactions). DynamoDB transactions exist but limit 25 items. PostgreSQL has had multi-table, cross-schema ACID transactions since its inception — this is non-negotiable for financial systems.

### PostgreSQL-Specific Advantages

**JSONB columns**: Gateway responses vary by provider (Stripe's JSON differs from Adyen's). We store the raw gateway response as JSONB with GIN indexes on frequently queried keys — giving us SQL query power with NoSQL flexibility.

**Row-level locking**: `SELECT FOR UPDATE SKIP LOCKED` is the secret weapon for building reliable job queues. The Settlement service uses this to claim settlement batches without distributed coordination.

**Table partitioning**: Transactions table partitioned by `created_at` month. This is critical: 1M transactions/day × 365 days = 365M rows/year. Without partitioning, queries slow down as the table grows. With partitioning, queries touch only the relevant month's partition.

**Listen/Notify**: Lightweight pub/sub within PostgreSQL — useful for cache invalidation without adding infrastructure.

### Why NOT MongoDB

MongoDB is document-oriented, which sounds good for variable payment payloads. But:
- Financial systems need joins (payment ↔ merchant ↔ gateway ↔ settlement)
- MongoDB's transactions are slower and more limited than PostgreSQL's
- Schema enforcement is critical for financial data — MongoDB's flexibility becomes a liability

### Why NOT DynamoDB

DynamoDB is excellent for simple key-value access patterns at massive scale. But:
- Reconciliation requires complex aggregations across millions of rows — DynamoDB charges per read unit
- Complex queries are expensive or impossible
- 25-item transaction limit is too restrictive for our outbox pattern

### Aurora PostgreSQL Advantages

| Feature | Value |
|---------|-------|
| Storage auto-scaling | 10GB → 128TB automatically |
| Read replicas | Up to 15 Aurora Replicas with < 100ms replication lag |
| Multi-AZ | Automatic failover in < 30 seconds |
| Backtrack | Rewind database to a point in time without restore |
| Parallel query | Offloads analytical queries to separate fleet |

---

## Consequences

### Positive
- ACID guarantees across all payment state transitions
- Partitioning strategy handles 365M+ rows efficiently
- Aurora's < 30s failover meets our RTO requirements
- JSONB handles heterogeneous gateway response schemas

### Negative
- Vertical scaling has limits (max 96 vCPUs, 768GB RAM on r5.24xlarge)
- Write scaling requires application-level sharding (handled via tenant-based sharding)
- Aurora costs more than RDS PostgreSQL (~20% premium)

### Mitigations
- Read replicas absorb 80% of queries (reporting, reconciliation)
- Connection pooling via PgBouncer (transaction mode) reduces connection overhead
- Tenant-based sharding defers write scaling concerns until > 100k merchants
