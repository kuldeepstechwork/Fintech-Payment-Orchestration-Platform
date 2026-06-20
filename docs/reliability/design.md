# Reliability Design
# Target: 99.99% Availability

## Retry Mechanisms

### Payment Service → Gateway

```
Retry policy: Exponential backoff with jitter
- Attempt 1: Immediate
- Attempt 2: 500ms + random(0-250ms)
- Attempt 3: 1000ms + random(0-500ms)
- Max retries: 3 (total 4 attempts)
- Max total time: ~8 seconds

Retry on: Connection timeout, 500-529 HTTP errors
No retry on: 4xx errors (declined cards, invalid tokens — not transient)
```

### Kafka Consumer Retry

```
Message processing failure:
- Attempt 1: Immediate
- Attempt 2: 1 second
- Attempt 3: 5 seconds
- Attempt 4: 30 seconds
- Attempt 5: 5 minutes
- After 5 failures: Send to DLQ topic (payment.events.DLQ)
```

### Webhook Delivery Retry

```
Delivery failure (endpoint returns 5xx or times out):
- Attempt 1: Immediate
- Attempt 2: 10 seconds
- Attempt 3: 30 seconds
- Attempt 4: 2 minutes
- Attempt 5: 10 minutes
- Attempt 6: 1 hour
- After 6 failures: DLQ, email alert to merchant
```

## Dead Letter Queues

Every Kafka topic has a corresponding DLQ:
- `payment.events` → `payment.events.DLQ`
- `settlement.events` → `settlement.events.DLQ`
- `notification.events` → `notification.events.DLQ`

DLQ messages include: original message, failure reason, retry count, timestamps.

DLQ monitoring: Alert when DLQ message count > 0 for > 10 minutes.
Resolution: Manual replay via admin API, or automated replay after root cause fix.

## Circuit Breaker States

```
CLOSED → OPEN: After 5 consecutive failures within 60 seconds
OPEN → HALF_OPEN: After 60 second timeout
HALF_OPEN → CLOSED: After 3 consecutive successful requests
HALF_OPEN → OPEN: On any failure during test

Effect of OPEN state:
- Requests to failed gateway immediately rejected (< 1ms)
- GatewayRouter selects fallback gateway
- Alerts fired to on-call
- Metrics recorded for postmortem
```

## Bulkhead Pattern

Services are isolated with resource limits:

```yaml
# Payment Service gets dedicated CPU/memory quota
resources:
  requests: { cpu: 500m, memory: 512Mi }
  limits:   { cpu: 2000m, memory: 2Gi }

# If one service goes OOM, Kubernetes kills that pod, not others
# PDB ensures other pods remain running
```

Thread pool isolation for gateway calls:
- Stripe: max 50 concurrent connections
- Adyen: max 50 concurrent connections
- If Stripe pool is exhausted, Adyen pool is unaffected

## Disaster Recovery

### RTO/RPO Targets
| Scenario | RTO | RPO |
|----------|-----|-----|
| Single pod failure | < 60s (automatic) | 0 (stateless pods) |
| AZ failure | < 5min (K8s reschedules) | 0 (multi-AZ DB) |
| Database failure | < 30s (Aurora failover) | < 5s (Aurora lag) |
| Full region failure | < 15min (DR activation) | < 30s (Global DB) |

### DR Architecture
- Aurora Global Database: primary (us-east-1) → replica (us-west-2) with < 1s replication lag
- EKS DR cluster in us-west-2: scaled down to 0 (activated on DR trigger)
- Kafka MSK: not replicated cross-region (Kafka's replication model makes this complex)
  - Mitigation: Use Kafka with 8760h retention → replay from beginning on DR
- Route 53 health checks: auto-failover DNS to us-west-2 if us-east-1 fails
- DR activation: automated runbook in AI Ops Service → human approval → DNS cutover

### DR Testing
- Monthly: Test read replica promotion (no customer impact)
- Quarterly: Full DR drill with traffic failover (1-2AM maintenance window)
- Annually: Complete data restoration from backup
