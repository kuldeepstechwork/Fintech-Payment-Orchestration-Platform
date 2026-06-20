# Low-Level Design (LLD) — Fintech Payment Orchestration Platform

> This document provides component-level implementation detail. For system-wide context, see [HLD.md](HLD.md).

---

## 1. Payment Service — Internal Architecture

### 1.1 Component Diagram

```mermaid
graph LR
    subgraph "Payment Service"
        RT[FastAPI Router<br/>CQRS dispatch]
        SA[Saga Orchestrator<br/>PaymentSagaOrchestrator]
        AG[Payment Aggregate<br/>DDD Root]
        GR[Gateway Router<br/>Score-based selection]
        CB[Circuit Breaker<br/>Redis-backed]
        GA[Gateway Adapters<br/>Stripe / Adyen / Braintree]
        OP[Outbox Publisher<br/>Debezium CDC]
        EV[Event Emitter<br/>Domain Events]
    end

    RT -->|POST /payments| SA
    SA --> AG
    SA --> GR
    GR --> CB
    CB --> GA
    AG --> EV
    EV --> OP
```

### 1.2 PaymentAggregate State Machine

```mermaid
stateDiagram-v2
    [*] --> INITIATING: create()
    INITIATING --> PENDING: fraud_check_pass()
    INITIATING --> FAILED: fraud_check_fail()
    PENDING --> AUTHORIZED: gateway_authorize()
    PENDING --> FAILED: gateway_decline()
    PENDING --> EXPIRED: ttl_exceeded()
    AUTHORIZED --> CAPTURED: capture()
    AUTHORIZED --> VOIDED: void()
    AUTHORIZED --> FAILED: capture_fail()
    CAPTURED --> SETTLED: settlement_complete()
    CAPTURED --> REFUNDED: full_refund()
    CAPTURED --> PARTIALLY_REFUNDED: partial_refund()
    FAILED --> [*]
    VOIDED --> [*]
    SETTLED --> [*]
    REFUNDED --> [*]
```

**State Transition Rules:**
- Only `VALID_TRANSITIONS[current_status]` states are allowed — everything else raises `InvalidStateTransitionError`
- Each transition increments `version` for optimistic locking
- Each transition creates a typed `DomainEvent` and appends to `_pending_events`
- `collect_events()` drains the list — must be called by the Saga after DB commit

### 1.3 Saga Orchestration Steps

```mermaid
sequenceDiagram
    participant C as Client
    participant S as SagaOrchestrator
    participant AG as PaymentAggregate
    participant F as FraudService
    participant GR as GatewayRouter
    participant GW as GatewayAdapter
    participant DB as PostgreSQL
    participant OB as OutboxTable

    C->>S: execute(request)
    S->>AG: create() → INITIATING
    S->>DB: INSERT payment + outbox (payment.initiated)
    S->>F: check_fraud(amount, merchant, card)
    
    alt fraud_score > 0.8
        S->>AG: transition(FAILED)
        S->>DB: UPDATE + outbox (payment.failed)
        S-->>C: 422 FRAUD_DETECTED
    else clean
        S->>AG: transition(PENDING)
        S->>GR: select_gateway(amount, currency, exclude=[])
        GR-->>S: gateway=stripe, score=0.87
        S->>GW: authorize(payment_data)
        
        alt success
            S->>AG: transition(AUTHORIZED)
            S->>GW: capture(gateway_payment_id)
            alt capture success
                S->>AG: transition(CAPTURED)
                S->>DB: UPDATE + outbox (payment.captured)
                S-->>C: 201 payment_id, status=CAPTURED
            else capture fail
                S->>GW: void(gateway_payment_id)
                S->>AG: transition(FAILED)
                S->>DB: UPDATE + outbox (payment.failed)
                S-->>C: 502 CAPTURE_FAILED
            end
        else gateway_decline (permanent)
            S->>AG: transition(FAILED)
            S->>DB: UPDATE + outbox (payment.failed)
            S-->>C: 422 CARD_DECLINED
        else circuit_open
            S->>GR: select_gateway(exclude=[stripe])
            Note over S,GR: Retry with next-best gateway
        end
    end
```

### 1.4 Database Schema — Payment Service

```sql
-- Core payment table with composite idempotency constraint
CREATE TABLE payments (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL,
    merchant_id     UUID NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    
    -- Financial data
    amount          BIGINT NOT NULL CHECK (amount > 0),  -- cents
    currency        CHAR(3) NOT NULL,
    
    -- Lifecycle
    status          VARCHAR(30) NOT NULL DEFAULT 'INITIATING',
    version         INTEGER NOT NULL DEFAULT 1,
    
    -- Gateway tracking
    gateway         VARCHAR(20),
    gateway_payment_id  VARCHAR(255),
    gateway_response    JSONB,
    
    -- PCI: No cardholder data stored
    card_last_four  CHAR(4),
    card_brand      VARCHAR(20),
    card_exp_month  SMALLINT,
    card_exp_year   SMALLINT,
    
    -- Audit
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    authorized_at   TIMESTAMPTZ,
    captured_at     TIMESTAMPTZ,
    failed_at       TIMESTAMPTZ,
    failure_reason  TEXT,
    failure_code    VARCHAR(50),
    
    -- Constraints
    CONSTRAINT uq_payment_idempotency UNIQUE (tenant_id, merchant_id, idempotency_key)
)
PARTITION BY RANGE (created_at);

-- Monthly partitions (automated via pg_partman in production)
CREATE TABLE payments_2024_01 PARTITION OF payments
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

-- Indexes
CREATE INDEX CONCURRENTLY ix_payments_merchant_status 
    ON payments (merchant_id, status) WHERE status NOT IN ('SETTLED', 'REFUNDED', 'FAILED');

CREATE INDEX CONCURRENTLY ix_payments_created_at 
    ON payments (created_at DESC);

CREATE INDEX CONCURRENTLY ix_payments_gateway_id 
    ON payments (gateway, gateway_payment_id) WHERE gateway_payment_id IS NOT NULL;

-- Transactional Outbox
CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id      UUID NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         JSONB NOT NULL,
    topic           VARCHAR(255) NOT NULL,
    partition_key   VARCHAR(255) NOT NULL,  -- payment_id for ordering
    published       BOOLEAN NOT NULL DEFAULT FALSE,
    published_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partial index — only unpublished events scanned by Debezium
CREATE INDEX ix_outbox_unpublished 
    ON outbox_events (created_at) WHERE published = FALSE;

-- Row Level Security
ALTER TABLE payments ENABLE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON payments
    USING (tenant_id = current_setting('app.current_tenant_id')::UUID);
```

---

## 2. Gateway Layer — Internal Design

### 2.1 Circuit Breaker State Machine

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: failures >= threshold (5)\nin window (60s)
    OPEN --> HALF_OPEN: timeout elapsed (60s)
    HALF_OPEN --> CLOSED: success_count >= 3
    HALF_OPEN --> OPEN: any failure
```

**Redis Key Structure:**
```
cb:state:{gateway_name}         → "CLOSED" | "OPEN" | "HALF_OPEN" (TTL: 300s)
cb:failures:{gateway_name}      → integer (INCR, TTL: 60s)
cb:last_failure:{gateway_name}  → unix timestamp
cb:half_open:{gateway_name}     → integer (success count)
```

**Why distributed state?** With 50+ payment-service pods, each pod having in-memory state means pod-1 may have opened its breaker while pod-2 routes to the same failing gateway. Redis ensures all pods share the same circuit state within milliseconds.

### 2.2 Gateway Routing Score Formula

```
score = acceptance_rate × 0.4
      + health_score × 0.3
      + cost_score × 0.2
      + latency_score × 0.1
```

| Factor | Weight | Source | Rationale |
|--------|--------|--------|-----------|
| `acceptance_rate` | 40% | Rolling 5-min window from Prometheus | Primary business metric — declined payments = lost revenue |
| `health_score` | 30% | Circuit breaker state | Hard block on degraded gateways |
| `cost_score` | 20% | Static config per gateway | Interchange optimization |
| `latency_score` | 10% | P95 from Prometheus | User experience, secondary to auth rate |

**Health score mapping:**
- CLOSED → 1.0 (healthy)
- HALF_OPEN → 0.5 (testing)
- OPEN → 0.0 (blocked)

**Cost score normalization:**
```python
# Avoids hardcoded threshold — adapts to configured gateways
cost_score = 1.0 - (gateway_cost - min_cost) / (max_cost - min_cost + 0.001)
```

---

## 3. Idempotency Layer — Implementation Detail

### 3.1 Two-Layer Idempotency

```mermaid
flowchart TD
    REQ[Incoming Request] --> CACHE{Redis Cache<br/>idempotency:{tenant}:{merchant}:{key}}
    CACHE -->|HIT: completed| RESP[Return cached response<br/>X-Idempotency-Replayed: true]
    CACHE -->|HIT: processing| CONF[Return 409<br/>Request in-flight]
    CACHE -->|MISS| LOCK[SET NX idempotency:lock:{key}<br/>ex=30s]
    LOCK -->|acquired| PROC[Process request]
    LOCK -->|not acquired| CONF
    PROC --> SAVE[Cache result in Redis<br/>ex=86400]
    SAVE --> DB[UNIQUE constraint<br/>tenant+merchant+idempotency_key]
    DB --> RESP2[Return result]
```

**Why two layers?**
1. **Redis lock** (`SET NX`): Fast, prevents concurrent duplicate processing (race condition). 30s TTL covers max processing time.
2. **DB unique constraint**: Durable guarantee even if Redis fails. Last line of defense.
3. **Redis cache**: Avoids re-processing successfully completed requests within 24h.

### 3.2 Redis Key Namespacing

```python
# Pattern: {prefix}:{tenant_id}:{entity_type}:{identifier}
f"idempotency:{tenant_id}:{merchant_id}:{idempotency_key}"  # idempotency
f"ratelimit:{tenant_id}:{merchant_id}:{endpoint}:{window}"  # rate limiting
f"cb:state:{gateway_name}"                                  # circuit breaker (global)
f"session:{tenant_id}:{token_jti}"                          # session cache
```

Tenant namespacing ensures a key collision in tenant A cannot affect tenant B.

---

## 4. Notification Service — Webhook Delivery

### 4.1 Delivery Pipeline

```mermaid
flowchart LR
    subgraph "Kafka"
        KT[payment.events]
    end

    subgraph "Notification Service"
        CO[Consumer]
        WD[WebhookDelivery]
        RT[RetryScheduler]
        DQ[DLQ Publisher]
    end

    KT --> CO --> WD
    WD -->|200 OK| DONE[✅ Success]
    WD -->|4xx| DONE2[❌ Permanent fail → DLQ]
    WD -->|5xx/timeout| RT
    RT -->|attempt 1-6<br/>10s,30s,2m,10m,1h,6h| WD
    RT -->|max retries| DQ
    DQ --> DLQ[(notification.events.DLQ)]
```

### 4.2 HMAC Signature Generation

```python
# Stripe-compatible webhook signature
timestamp = int(time.time())
signed_payload = f"{timestamp}.{json.dumps(body)}"
signature = hmac.new(
    secret.encode('utf-8'),
    signed_payload.encode('utf-8'),
    hashlib.sha256
).hexdigest()

# Header: t=1234567890,v1=abc123def456...
```

**Merchant verification:**
```python
# Merchant validates on their end:
parts = header.split(',')
timestamp = int(parts[0].split('=')[1])
signature = parts[1].split('=')[1]

# Replay attack prevention: reject if |now - timestamp| > 300s
if abs(time.time() - timestamp) > 300:
    raise WebhookReplayError("Timestamp too old")
```

---

## 5. AI Ops Service — Agent Architecture

### 5.1 LangGraph State Machine

```mermaid
stateDiagram-v2
    [*] --> agent: user_query
    agent --> tools: has tool_calls
    agent --> rag_search: iteration < 2 AND no tool_calls
    agent --> synthesize: iteration >= 2 OR sufficient_context
    tools --> agent: tool results
    rag_search --> agent: retrieved_context
    synthesize --> [*]: final_response
```

### 5.2 Agent State Schema

```python
class AgentState(TypedDict):
    messages: Annotated[List[BaseMessage], operator.add]  # append-only
    context: Dict[str, Any]   # metrics, logs, traces fetched by tools
    iteration: int             # prevents infinite loops (max: 5)
    final_response: Optional[str]

# Tools available to the agent:
TOOLS = [
    search_logs,         # Elasticsearch/CloudWatch query
    get_metric_values,   # Prometheus PromQL
    get_anomalies,       # Statistical outlier detection
    get_trace,           # Jaeger trace lookup
    get_failed_traces,   # Failed span analysis
]
```

### 5.3 RAG Document Indexing

```python
# Documents indexed into Qdrant (1536-dim vectors, cosine similarity)
RUNBOOKS = [
    {
        "id": "runbook-stripe-timeout",
        "content": "When Stripe P99 > 3s: Check Stripe status page. "
                   "Increase circuit breaker timeout to 120s. "
                   "Route all traffic to Adyen via feature flag...",
        "metadata": {"type": "runbook", "service": "payment-service", "severity": "high"}
    },
    # ... 50+ runbooks and past incident reports
]

# Retrieval: top-3 similar documents, score > 0.75
results = qdrant.search(
    collection_name="ops_knowledge",
    query_vector=embeddings.embed_query(user_query),
    limit=3,
    score_threshold=0.75
)
```

---

## 6. Multi-Tenancy Implementation

### 6.1 Tenant Context Propagation

```python
# 1. JWT decoded at API Gateway
payload = {
    "sub": "usr_abc123",
    "tenant_id": "ten_xyz789",
    "merchant_id": "mer_def456",
    "plan": "enterprise",
    "scopes": ["payments:write", "payments:read"],
    "jti": "unique-token-id"  # for revocation
}

# 2. TenantMiddleware sets ContextVar (async-safe, no thread-local issues)
current_tenant_id: ContextVar[str] = ContextVar('tenant_id')
current_merchant_id: ContextVar[str] = ContextVar('merchant_id')

# 3. PostgreSQL session variable (for RLS)
await db.execute(
    text("SET LOCAL app.current_tenant_id = :tenant_id"),
    {"tenant_id": tenant_id}
)

# 4. RLS policy enforces isolation
# Any query on `payments` automatically filtered by tenant_id
# A bug that omits WHERE clause cannot leak cross-tenant data
```

### 6.2 Redis Tenant Namespacing

All Redis keys prefixed with `{tenant_id}:` to prevent cross-tenant collisions:

```python
class TenantAwareRedis:
    def __init__(self, redis: Redis, tenant_id: str):
        self._redis = redis
        self._tenant_id = tenant_id
    
    def _key(self, key: str) -> str:
        return f"{self._tenant_id}:{key}"
    
    async def get(self, key: str) -> Optional[str]:
        return await self._redis.get(self._key(key))
```

---

## 7. Observability — Instrumentation Detail

### 7.1 Custom Metrics

```python
# Payment-specific business metrics
payment_counter = Counter(
    'payments_total',
    'Total payments processed',
    ['tenant_id', 'gateway', 'status', 'currency']
)

payment_duration = Histogram(
    'payment_processing_duration_seconds',
    'Payment end-to-end processing time',
    ['gateway', 'status'],
    buckets=[0.05, 0.1, 0.2, 0.5, 1.0, 2.0, 5.0, 10.0]
)

gateway_circuit_state = Gauge(
    'circuit_breaker_state',
    'Gateway circuit breaker state (0=CLOSED, 1=OPEN, 2=HALF_OPEN)',
    ['gateway']
)

kafka_consumer_lag = Gauge(
    'kafka_consumer_lag_messages',
    'Messages behind head of partition',
    ['consumer_group', 'topic', 'partition']
)
```

### 7.2 Trace Context Propagation

```python
# OpenTelemetry trace propagated via W3C headers
tracer = trace.get_tracer(__name__)

async def process_payment(request: PaymentRequest, trace_context: dict):
    with tracer.start_as_current_span(
        "payment.process",
        attributes={
            "payment.merchant_id": request.merchant_id,
            "payment.amount": request.amount,
            "payment.currency": request.currency,
            "payment.gateway": selected_gateway,
        }
    ) as span:
        # Kafka message includes trace context for cross-service correlation
        message_headers = {
            "traceparent": format_traceparent(span.context),
            "tracestate": format_tracestate(span.context),
        }
```

---

## 8. API Contract Specifications

### 8.1 POST /v1/payments

**Request:**
```json
{
  "amount": 10000,
  "currency": "USD",
  "card_token": "tok_visa_4242",
  "description": "Order #12345",
  "metadata": {"order_id": "ord_abc123"},
  "capture_method": "automatic"
}
```

**Headers:**
```
Authorization: Bearer {jwt_token}
Idempotency-Key: {client-generated UUID}
X-Request-ID: {uuid}
```

**Success Response (201):**
```json
{
  "id": "pay_abc123",
  "status": "CAPTURED",
  "amount": 10000,
  "currency": "USD",
  "gateway": "stripe",
  "gateway_payment_id": "pi_3OxYz...",
  "card_last_four": "4242",
  "card_brand": "visa",
  "captured_at": "2024-01-15T10:30:00Z",
  "created_at": "2024-01-15T10:29:58Z"
}
```

**Error Response (422 — Card Declined):**
```json
{
  "error": {
    "code": "CARD_DECLINED",
    "message": "Your card was declined.",
    "decline_code": "insufficient_funds",
    "payment_id": "pay_xyz789"
  }
}
```

### 8.2 Kafka Event Schema

```json
{
  "event_id": "evt_abc123",
  "event_type": "payment.captured",
  "schema_version": "1.0",
  "occurred_at": "2024-01-15T10:30:00Z",
  "tenant_id": "ten_xyz789",
  "merchant_id": "mer_def456",
  "payment_id": "pay_abc123",
  "data": {
    "amount": 10000,
    "currency": "USD",
    "gateway": "stripe",
    "gateway_payment_id": "pi_3OxYz..."
  }
}
```

**Key design choices:**
- `schema_version` enables consumers to handle breaking changes gracefully
- `event_id` UUID used for consumer idempotency (deduplicate retried messages)
- Partition key = `payment_id` ensures all events for a payment land on same partition → guaranteed ordering

---

## 9. Security Implementation Details

### 9.1 API Key Lifecycle

```
1. Merchant requests API key → POST /v1/api-keys
2. System generates: raw_key = "pk_live_" + secrets.token_urlsafe(32)
3. System stores: key_hash = SHA-256(raw_key), key_prefix = raw_key[:12]
4. System returns: raw_key (shown ONCE, never again)
5. Merchant uses: Authorization: Bearer pk_live_xxxxx...
6. API Gateway: lookup by key_prefix, verify SHA-256(provided) == stored_hash
7. Revocation: DELETE /v1/api-keys/{key_id} → soft delete, immediate effect
```

**Why prefix lookup?** Full-table SHA-256 scan is O(n). Key prefix (12 chars) narrows to ~1 row, then constant-time hash comparison.

### 9.2 Secrets Rotation

```yaml
# ExternalSecrets Operator — auto-rotation from AWS Secrets Manager
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: payment-service-db-creds
spec:
  refreshInterval: 1h           # Poll for new secret version hourly
  secretStoreRef:
    name: aws-secrets-manager
    kind: ClusterSecretStore
  target:
    name: payment-db-credentials
    creationPolicy: Owner
  data:
    - secretKey: DATABASE_URL
      remoteRef:
        key: prod/payment-service/db-credentials
        version: AWSCURRENT
```

Secrets Manager rotates Aurora credentials every 30 days. ExternalSecrets pulls the new value within 1 hour. Pods pick up the change on next restart (or via secret reload sidecar).

---

*Last updated: 2024-01-15 | Version: 1.0*
