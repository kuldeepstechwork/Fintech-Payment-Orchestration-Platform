# Scalability Design
# Target: 1 Million Transactions/Day

## Traffic Analysis

| Metric | Value | Derivation |
|--------|-------|-----------|
| Transactions/day | 1,000,000 | Given requirement |
| Average TPS | 11.6 | 1M ÷ 86,400s |
| Peak hour TPS | 35 | 3× avg (evening peak) |
| Burst TPS | 100 | 3× peak (Black Friday) |
| Burst capacity | 1,000 | Design target (10× burst) |
| API calls per transaction | ~5 | initiate + status + webhook + audit + settle |
| Total API calls/day | 5,000,000 | 5 × 1M |
| Kafka events/day | 7,000,000 | ~7 events per transaction lifecycle |

## Bottleneck Analysis

### Identified Bottlenecks (before mitigation)

**1. Database Write Throughput**
- Problem: Aurora primary handles all writes. At 1M transactions/day + outbox events, that's ~2M writes/day = 23 writes/sec average, 70 writes/sec peak.
- Aurora can handle 30,000+ writes/sec for simple inserts — this is NOT a bottleneck at 1M/day.
- Bottleneck emerges at ~100M transactions/day.

**2. Kafka Consumer Processing**
- Problem: If a settlement event takes 500ms to process, a single consumer handles 2 events/sec = 172,800/day.
- At 1M events/day, we need at minimum 6 consumers in parallel.
- Solution: 30 Kafka partitions per topic → 30 parallel consumers possible.

**3. Payment Gateway Rate Limits**
- Stripe: 100 requests/sec per account (configurable)
- Adyen: 100 requests/sec default
- Solution: Multi-gateway routing distributes load. 3 gateways × 100 RPS = 300 RPS capacity.

**4. Redis Connection Pool**
- Problem: At 1,000 TPS, every payment hits Redis for idempotency check + rate limit = 2,000 Redis ops/sec.
- Redis can handle 100,000+ ops/sec on cache.r6g.large.
- Not a bottleneck.

**5. Connection Pool Exhaustion**
- Problem: At 1,000 TPS, if each payment holds a DB connection for 50ms, we need 50 concurrent connections.
- Solution: PgBouncer (transaction mode) pools connections. 200 app connections → 20 real DB connections.

## Scaling Strategy

### Horizontal Scaling (Primary Strategy)

```mermaid
graph LR
    subgraph "Auto-Scaling Layer"
        HPA[HPA: CPU/RPS metric]
        KEDA[KEDA: Kafka lag metric]
    end

    subgraph "Payment Service Pods"
        P1[Pod 1]
        P2[Pod 2]
        P3[...]
        P_N[Pod N]
    end

    HPA -->|"Scale up when CPU > 60%"| P1 & P2 & P3 & P_N
    KEDA -->|"Scale consumers on lag"| P1 & P2 & P3 & P_N
```

### Auto-Scaling Configuration

| Service | Min Pods | Max Pods | Scale Trigger | Scale Rate |
|---------|----------|----------|---------------|------------|
| Payment Service | 5 | 100 | CPU > 60% OR RPS > 100/pod | +10 pods/min |
| Settlement Service | 2 | 50 | Kafka lag > 100 messages | +5 pods/min |
| API Gateway | 3 | 30 | CPU > 60% | +3 pods/min |
| Notification Service | 2 | 20 | Kafka lag > 500 messages | +2 pods/min |

### Database Scaling

**Read Scaling**: Aurora read replicas absorb 80% of queries
- Dashboard queries → read replica
- Status checks → read replica (with 100ms eventual consistency)
- Settlement reports → dedicated analytics replica
- Write path (payment create/update) → primary only

**Connection Scaling**: PgBouncer in transaction mode
- Each pod has 10 connections to PgBouncer
- PgBouncer maintains 50 real DB connections
- 100 pods × 10 connections = 1,000 logical connections → 50 real DB connections

### Kafka Scaling

**Partition Strategy**: 30 partitions per topic
- partition_key = payment_id (consistent routing, all events for a payment on same partition)
- Allows up to 30 parallel consumers per consumer group
- Adding partitions later is possible but requires consumer group restart → plan upfront

**Producer Optimization**:
- Batch size: 16KB (amortize network round-trips)
- linger.ms: 5ms (slight delay allows batching)
- compression.type: lz4 (fast compression, 3-4× size reduction)

### Cache Strategy

**Payment Service Redis Usage**:

| Data | Key Pattern | TTL | Size/Entry |
|------|-------------|-----|-----------|
| Idempotency keys | `idem:{tenant}:{merchant}:{key}` | 24h | ~200 bytes |
| Rate limit windows | `rate:{merchant}:{endpoint}` | 60s | ~500 bytes |
| Merchant config | `merchant:config:{id}` | 5min | ~2KB |
| Gateway health | `cb:state:{gateway}` | 60s | ~20 bytes |
| JWT blacklist | `jwt:revoked:{jti}` | token TTL | ~100 bytes |

**Memory Estimation** (1M/day = 11.6 TPS average):
- Idempotency keys: 1M × 200B = 200MB/day (auto-expire in 24h)
- Active keys at any time: ~500MB
- Total Redis memory required: ~2GB → cache.r6g.large (6.38GB) is sufficient

## Reliability Under Scale

### 99.99% Availability Math

```
Allowed downtime = 365 days × 24h × 60min × (1 - 0.9999) = 52.6 minutes/year
= 4.38 minutes/month
= ~1 minute/week
```

**Failure Budget Allocation**:
- Planned maintenance: 30 min/year (rolling deployments → zero downtime)
- Unplanned failures: 22.6 min/year
- AWS infrastructure SLA violations: allowed 5 min/year

**Availability through redundancy**:
- 3 pods across 3 AZs: single AZ failure → 67% capacity → HPA restores in < 5min
- Aurora Multi-AZ failover: < 30 seconds
- Redis Multi-AZ failover: < 60 seconds
- Combined MTTF calculation: system fails only if 2 of 3 AZs fail simultaneously (astronomically rare)
