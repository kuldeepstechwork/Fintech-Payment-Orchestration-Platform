# System Design Document — Fintech Payment Orchestration Platform

> **Audience:** Engineering leads, Solution Architects, Technical Interview evaluators  
> **Purpose:** Comprehensive system design from first principles — requirements through tradeoffs

---

## 1. Problem Statement

Design a payment orchestration platform that:
- Processes payments across multiple gateways (Stripe, Adyen, Braintree)
- Handles 1 million transactions per day at 99.99% availability
- Ensures zero financial data loss (RPO < 30 seconds)
- Complies with PCI DSS Level 1
- Supports multiple merchants (multi-tenancy) with strict data isolation

**The hard problems:**
1. A payment must not be double-charged even if the client retries
2. A payment that partially completes (authorized but not captured) must compensate correctly
3. A gateway failure must not cascade to platform failure
4. Settlement must reconcile to the cent across millions of transactions

---

## 2. Scale Estimation

### 2.1 Traffic Analysis

```
Daily transactions:  1,000,000
Average per second:  1,000,000 / 86,400 = 11.6 TPS
Peak (3× average):  35 TPS
Burst (flash sale): 100 TPS  
Design target:      1,000 TPS (10× headroom for spikes)
```

### 2.2 Storage Estimation

```
Per payment record:  ~2KB (JSON metadata, gateway response)
Daily storage:       1,000,000 × 2KB = 2GB/day
Annual storage:      730GB/year
7-year retention:    ~5TB (with compression: ~1.5TB)

Kafka:
  Daily events:      ~5M events (5 events per payment average)
  Event size:        ~500 bytes
  Daily throughput:  5M × 500B = 2.5GB/day
  7-year retention:  ~6TB (MSK tiered storage → S3)
```

### 2.3 Bandwidth Estimation

```
Inbound API:         1,000 TPS × 2KB payload = 2MB/s
Kafka throughput:    5,000 TPS × 500B = 2.5MB/s
Database writes:     1,000 TPS × 2KB = 2MB/s
Gateway calls:       1,000 TPS × 1KB = 1MB/s
Total egress:        ~10MB/s (well within AWS limits)
```

---

## 3. High-Level Design

### 3.1 Core Components

```
Client → CloudFront (CDN) → ALB → API Gateway → Payment Service
                                              → Merchant Service
                                              → Settlement Service
                                              → Notification Service
                                              → Audit Service
                                              → AI Ops Service
```

### 3.2 Data Flow for Payment Processing

```
1. Client POSTs /v1/payments with Idempotency-Key header
2. API Gateway: validates JWT, checks rate limit, forwards to Payment Service
3. Payment Service: checks Redis for duplicate idempotency key
4. Payment Service: creates Payment record (INITIATING) + OutboxEvent in ONE transaction
5. Payment Service: calls fraud check microservice (sync, <50ms)
6. Payment Service: selects best gateway (score-based routing)
7. Payment Service: calls Stripe API (authorize → capture)
8. Payment Service: updates Payment record (CAPTURED) + appends OutboxEvent in ONE transaction
9. Debezium: reads OutboxEvent table via CDC, publishes to Kafka
10. Settlement/Audit/Notification: each consume payment.events with own consumer group
11. Client: receives 201 with payment_id and CAPTURED status
```

**Why steps 4 and 8 must be atomic:**
If we write to DB and then publish to Kafka separately, a crash between the two leaves state diverged. The Outbox pattern writes both in the same DB transaction. Debezium reads the committed outbox row and publishes — exactly once delivery.

---

## 4. Deep Dive: Distributed Transaction Problem

### 4.1 The Problem

A payment authorization spans:
- Fraud check (external service)
- Gateway API call (Stripe/Adyen)
- Database write
- Event publication

If the gateway call succeeds but the DB write fails, we've charged the card but have no record. If the DB write succeeds but Kafka publish fails, downstream services (settlement, notification) never know.

### 4.2 The Solution: Saga + Outbox

**Saga Pattern (Orchestrator style):**
```python
class PaymentSagaOrchestrator:
    async def execute(self, request):
        payment = await self._create_payment()        # Step 1: DB record
        
        if not await self._fraud_check(payment):      # Step 2: Fraud
            await self._fail(payment, "FRAUD")
            return
        
        gateway = await self._select_gateway()        # Step 3: Route
        
        try:
            auth = await self._authorize(gateway)     # Step 4: Charge card
            await self._capture(auth)                 # Step 5: Capture
        except GatewayDeclineError:
            await self._fail(payment, "DECLINED")     # Compensation: mark failed
        except Exception:
            await self._compensate_void(auth)         # Compensation: void auth
            await self._fail(payment, "ERROR")
```

**Why orchestrator over choreography?**
With choreography, each service reacts to events. When a payment fails mid-saga, which service triggers compensation? Orchestrator puts all compensation logic in one place — easier to audit, test, and debug.

**Transactional Outbox Pattern:**
```python
# One transaction — both writes succeed or both fail
async with db.begin():
    await db.execute(update_payment_status)
    await db.execute(insert_outbox_event)
# After commit: Debezium reads outbox → Kafka publish
# Guarantee: payment status and event are always in sync
```

---

## 5. Deep Dive: Idempotency

### 5.1 The Duplicate Payment Problem

Network unreliability means clients retry. Without idempotency:
```
Client → POST /v1/payments → Server processes → Response lost in network
Client → POST /v1/payments (retry) → Server processes AGAIN → Double charge!
```

### 5.2 Multi-Layer Solution

**Layer 1 — Redis atomic lock (prevents concurrent duplicates):**
```python
# SET NX = set only if key doesn't exist (atomic)
acquired = await redis.set(
    f"idempotency:lock:{tenant_id}:{key}",
    "processing",
    nx=True,       # Only set if not exists
    ex=30          # Expire in 30s (covers max processing time)
)
if not acquired:
    return 409  # Request already in-flight
```

**Layer 2 — Redis response cache (returns same result for repeats):**
```python
cached = await redis.get(f"idempotency:{tenant_id}:{key}")
if cached:
    response_data = json.loads(cached)
    return Response(
        content=response_data['body'],
        status_code=response_data['status'],
        headers={"X-Idempotency-Replayed": "true"}
    )
```

**Layer 3 — Database unique constraint (durable guarantee):**
```sql
CONSTRAINT uq_payment_idempotency UNIQUE (tenant_id, merchant_id, idempotency_key)
```
Even if Redis fails or is cleared, re-insertion raises IntegrityError → 409.

---

## 6. Deep Dive: Reliability Design

### 6.1 Availability Budget

```
Target:    99.99% availability
Downtime:  52.6 minutes/year
Budget per failure: ~5 minutes (10-12 incidents/year)
```

### 6.2 Failure Modes and Mitigations

| Failure | Detection | Mitigation | Recovery Time |
|---------|-----------|------------|---------------|
| Pod crash | Liveness probe (10s) | Auto-restart, PDB ensures 4 pods minimum | < 60s |
| AZ failure | ALB health checks | Multi-AZ deployment, traffic re-routes | < 5 min |
| DB primary failure | Aurora health check | Aurora failover to replica | < 30s |
| Gateway outage | Circuit breaker | Route to fallback gateway | < 1s |
| Kafka broker failure | ISR monitoring | 3 replicas, min.insync.replicas=2 | < 30s |
| Redis failure | Connection timeout | Degrade gracefully — skip idempotency cache | < 30s |
| Region failure | Route53 health check | DR region promotion | < 15 min |

### 6.3 Circuit Breaker Design

```
Threshold:     5 failures within 60 seconds
Timeout:       60 seconds in OPEN state  
Recovery:      3 consecutive successes in HALF_OPEN → CLOSED

Why distributed (Redis-backed)?
  50+ pods × each with own in-memory state = 50 independent breakers
  Pod-1 opens breaker, Pod-2-50 still routing to failing gateway
  Redis state: 1 breaker shared across all pods
  Lag: ~1ms Redis round-trip vs. preventing thousands of failing calls
```

### 6.4 Graceful Degradation

**If Redis is down:**
- Skip idempotency cache check (fallback to DB constraint)
- Skip rate limiting (log, alert, degrade to pass-through)
- Payment processing continues

**If a gateway is down (circuit open):**
- Route to next-best gateway (exclude=[failed_gateway])
- If all gateways down: return 503 with `Retry-After: 30` header

**If Kafka is down:**
- Payment still processes (gateway call succeeds)
- Outbox events accumulate in DB
- Debezium resumes publishing when Kafka recovers
- Settlement/Notification delayed but no data loss

---

## 7. Deep Dive: Scalability Design

### 7.1 Horizontal Scaling Strategy

```
Payment Service:
  Min replicas:  4 (PDB guarantees minimum)
  Max replicas:  50 (HPA ceiling)
  Scale trigger: CPU > 60% OR RPS > 100 per pod
  Scale-up lag:  30 seconds (fast)
  Scale-down lag: 300 seconds (slow — avoids oscillation)

Settlement Service:
  Trigger:       Kafka consumer lag > 100 messages (KEDA)
  Scale-up:      1 pod per 100 messages of lag
  Result:        Processes backlog proportionally

Database:
  Write scale:   Single Aurora primary (sufficient at 35 TPS — Aurora handles 100K writes/s)
  Read scale:    15 Aurora read replicas behind PgBouncer
  Query pattern: All GET requests → read replica pool
  Sharding trigger: Only when primary CPU > 80% sustained 30 min (not yet needed at 1M/day)
```

### 7.2 Caching Strategy

```
Layer 1 — Application cache (Redis):
  Merchant config:    TTL 5min (rarely changes)
  JWT validation:     TTL = token expiry
  Idempotency:        TTL 24h
  Gateway metrics:    TTL 30s (scoring inputs)

Layer 2 — Database:
  PgBouncer:          1000 logical → 50 real connections
  Connection pool:    SQLAlchemy pool_size=20, max_overflow=30

Layer 3 — Read replicas:
  Separate endpoint for GET queries (read-after-write NOT guaranteed)
  Acceptable for payment list/status queries
  NOT used for idempotency checks (must read own write)
```

### 7.3 Kafka Partitioning Strategy

```
payment.events:     30 partitions
partition key:      payment_id (consistent hashing)

Why 30 partitions?
  Target throughput: 1000 TPS × 5 events = 5000 events/s
  Per partition max: ~1000 events/s (conservative)
  Required: 5000 / 1000 = 5 partitions minimum
  Growth headroom: 6× overhead for future 5M transactions/day
  
Ordering guarantee:
  All events for payment-123 always on same partition
  → Settlement, Audit, Notification see events in order
```

---

## 8. Deep Dive: Multi-Tenancy

### 8.1 Tenant Isolation Model

```
Authentication:  JWT contains tenant_id, merchant_id
Transport:       mTLS between services (Istio)
Application:     ContextVar propagation, Redis key namespacing
Database:        PostgreSQL Row Level Security (RLS)
Kafka:           Tenant-scoped topics not implemented (shared topics, consumer filters)
```

### 8.2 Why Row Level Security over Schema-per-Tenant

```
Schema-per-tenant:
  Pro:  Strongest isolation, schema-level backups
  Con:  1000 tenants = 1000 schemas = DDL migration hell
        Connection pool per schema = poor resource utilization

Shared table + RLS:
  Pro:  One migration, one connection pool
  Con:  Must verify RLS policy on every query path
  
Choice: RLS for this platform. With Postgres 16, RLS overhead is ~2-5% CPU.
Compensating control: Comprehensive integration tests that verify tenant isolation.
```

### 8.3 Plan-Based Rate Limiting

```python
PLAN_LIMITS = {
    "basic":      {"rpm": 100,   "daily": 10_000},
    "pro":        {"rpm": 1_000, "daily": 100_000},
    "enterprise": {"rpm": 10_000, "daily": None},  # Unlimited
}
```

Redis sliding window algorithm (Lua script ensures atomicity):
```lua
local key = KEYS[1]
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local now = tonumber(ARGV[3])

redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
local count = redis.call('ZCARD', key)

if count >= limit then
    return 0  -- Rate limited
end

redis.call('ZADD', key, now, now .. math.random())
redis.call('EXPIRE', key, math.ceil(window / 1000))
return 1  -- Allowed
```

---

## 9. Deep Dive: Security Design

### 9.1 Authentication Flow

```
Merchant → POST /v1/auth/token (client_id + client_secret)
Platform → validates credentials → returns JWT (15 min expiry)
Merchant → uses JWT for all API calls
Platform → JWT middleware validates: signature, expiry, tenant claim, jti (revocation check)

For M2M (automated systems):
Merchant → uses API key (pk_live_...)
Platform → prefix lookup → SHA-256 comparison → extract tenant context from key metadata
```

### 9.2 PCI DSS Scope Reduction

**What we store (in scope):**
- Card last 4 digits (allowed)
- Card brand, expiry month/year (allowed)
- Token from gateway (tokenization reference)

**What we NEVER store (out of scope):**
- Full PAN (card number)
- CVV/CVC
- Full magnetic stripe data

**Scope reduction benefit:**
```
Traditional storage:  Full PCI Level 1 — 300+ security controls
Tokenization model:   ~60% fewer controls (no cardholder data environment)
Annual audit cost:    ~$250K saved on PCI compliance audit
```

### 9.3 Encryption Strategy

| Data State | Method | Key Management |
|------------|--------|----------------|
| In transit (external) | TLS 1.3 minimum | AWS ACM |
| In transit (internal) | mTLS via Istio | Istio SPIFFE/SVID (24h rotation) |
| At rest (PostgreSQL) | AES-256 (Aurora encryption) | AWS KMS, CMK per environment |
| At rest (Kafka) | AES-256 (MSK encryption) | AWS KMS |
| At rest (Redis) | AES-256 (ElastiCache) | AWS KMS |
| Secrets | AWS Secrets Manager | IAM role-based access |

---

## 10. AI Operations Design

### 10.1 Why LangGraph over Simple Chain

```
Simple LangChain chain: Input → Prompt → LLM → Output
  Problem: Cannot reason iteratively. Cannot call tools and reflect on results.

LangGraph stateful agent:
  Agent → sees metrics → decides to check logs → sees anomaly → queries trace → synthesizes
  Key: Iterative reasoning with tool results fed back to LLM
  
Real scenario:
  Query: "Why is latency high?"
  Iteration 1: Agent calls get_metric_values → sees DB query time spiking
  Iteration 2: Agent calls search_logs → finds "connection pool exhausted" warnings
  Iteration 3 (RAG): Retrieves runbook "DB connection exhaustion" → recommends PgBouncer restart
  Synthesis: "[ROOT CAUSE] Connection pool saturated. [FIX] Restart PgBouncer or increase pool_size"
```

### 10.2 RAG Architecture

```
Index time (offline):
  Runbooks → Text chunks (512 tokens, 50 token overlap)
  Chunks → OpenAI text-embedding-3-small (1536 dims)
  Vectors → Qdrant collection "ops_knowledge"
  
Query time (online):
  User query → text-embedding-3-small → 1536-dim vector
  Qdrant → cosine similarity search → top-3 docs (threshold: 0.75)
  Retrieved context → injected into agent prompt
  
Why cosine similarity threshold 0.75?
  < 0.75: Retrieval noise (unrelated docs hurt more than help)
  > 0.75: Relevant enough to provide useful operational context
```

---

## 11. Architecture Tradeoffs — Explicit Decisions

### 11.1 Synchronous vs Asynchronous

| Operation | Choice | Reason |
|-----------|--------|--------|
| Fraud check | **Sync** | Result needed before gateway call. 50ms SLA acceptable. |
| Gateway authorize | **Sync** | Client waits for payment result. Async would require polling. |
| Audit logging | **Async (Kafka)** | Non-blocking. Eventual consistency acceptable. 7-year retention from Kafka replay. |
| Webhook delivery | **Async (Kafka)** | Merchant webhook may be slow/unavailable. Retry needed. |
| Settlement calculation | **Async (Kafka)** | Business-day scheduling. Real-time not required. |

### 11.2 Eventual vs Strong Consistency

| Data | Consistency | Reason |
|------|-------------|--------|
| Payment status | **Strong** (primary DB) | Can't tell merchant their payment succeeded when it failed |
| Merchant config | **Eventual** (5-min cache) | Stale config is acceptable — rate limits, routing preferences |
| Audit trail | **Eventual** (Kafka consumer) | ~100ms delay acceptable for compliance log |
| Settlement totals | **Eventual** (hourly batch) | T+1 settlement — real-time not required |
| Rate limit counters | **Eventual** (Redis TTL) | Slightly over-limit is acceptable, under-limit is not |

### 11.3 What We'd Do Differently at 10M/Day

```
Current (1M/day):  Single Aurora primary, 15 read replicas
10M/day bottleneck: Aurora primary write throughput (~100K writes/s — plenty)
                    Actually bottleneck would be: application servers (just add pods)

Real scale inflection: 100M/day
  → Shard payments table by merchant_id (consistent hash)
  → Each shard: own Aurora cluster
  → Tradeoff: cross-shard queries (monthly reports) become complex
  → Solution: CQRS — write to sharded Aurora, async sync to Redshift for analytics
```

---

## 12. Lessons from Production Payment Systems

### 12.1 What This Design Gets Right

1. **Idempotency is first-class**, not bolted on. Every write path checks idempotency before processing.

2. **Circuit breakers are distributed.** With 50 pods, in-memory circuit breakers are dangerous. Redis state propagates failure detection in <1ms.

3. **Outbox pattern over dual writes.** "Write to DB, then publish to Kafka" fails at the second step. Outbox makes this atomic.

4. **PCI scope reduction.** Storing card tokens (not PANs) reduces PCI scope by ~60%. This is not a nice-to-have — it's the difference between a manageable audit and a months-long compliance exercise.

5. **Separate read/write paths.** CQRS prevents analytics queries from impacting payment write throughput.

### 12.2 Known Limitations

| Limitation | Impact | Mitigation |
|------------|--------|------------|
| Single Kafka cluster | Regional single point | MSK Multi-Region Replication (planned) |
| Synchronous fraud check | Adds 30-50ms latency | Pre-scoring merchants, caching fraud models |
| Aurora write latency | 5-20ms per write | Acceptable at current scale |
| Cold start on new pods | First request ~500ms | Startup probe with 30s buffer |

---

*Last updated: 2024-01-15 | Version: 1.0*
