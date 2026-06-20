# Database Design
# Fintech Payment Orchestration Platform

## 1. Database Architecture

Each service owns its database — no shared schemas between services. This is a hard boundary.

```mermaid
erDiagram
    %% Payment Service Database
    payments {
        uuid id PK
        string tenant_id
        uuid merchant_id FK
        string idempotency_key
        string status
        int amount
        string currency
        int captured_amount
        int refunded_amount
        string payment_method
        string card_brand
        string card_last_four
        string card_fingerprint
        string gateway
        string gateway_payment_id
        json gateway_response
        json metadata
        timestamp created_at
        timestamp authorized_at
        timestamp captured_at
        int version
    }

    outbox_events {
        uuid id PK
        uuid aggregate_id
        string aggregate_type
        string event_type
        json payload
        int published
        timestamp created_at
    }

    %% Merchant Service Database
    merchants {
        uuid id PK
        string tenant_id
        string name
        string email
        string business_name
        string status
        string plan
        string country
        string currency
        json gateway_preferences
        json routing_rules
        json webhook_config
        timestamp created_at
    }

    api_keys {
        uuid id PK
        uuid merchant_id FK
        string key_hash
        string key_prefix
        string environment
        json scopes
        bool is_active
        timestamp expires_at
    }

    %% Settlement Service Database
    settlements {
        uuid id PK
        uuid merchant_id FK
        string tenant_id
        string status
        int amount
        int fee_amount
        int net_amount
        string currency
        timestamp settlement_date
        json payment_ids
        timestamp settled_at
    }

    %% Audit Service Database
    audit_logs {
        uuid id PK
        uuid event_id
        string event_type
        uuid aggregate_id
        string aggregate_type
        string tenant_id
        uuid merchant_id
        string actor_id
        string ip_address
        json payload
        timestamp created_at
    }
```

## 2. Partitioning Strategy

### Payments Table — Range Partitioning by Month

At 1M transactions/day, the payments table grows by ~365M rows/year. Without partitioning, queries degrade as the table grows. With monthly range partitions:

```sql
-- Parent table
CREATE TABLE payments (
    id          UUID NOT NULL,
    tenant_id   VARCHAR(50) NOT NULL,
    merchant_id UUID NOT NULL,
    status      VARCHAR(30) NOT NULL,
    amount      INTEGER NOT NULL,
    currency    VARCHAR(3) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL,
    ...
) PARTITION BY RANGE (created_at);

-- Monthly partitions (created by automation)
CREATE TABLE payments_2024_01 PARTITION OF payments
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE payments_2024_02 PARTITION OF payments
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

-- Index on each partition automatically
-- Queries filtering by created_at only touch the relevant partition
```

**Key insight**: A query like `WHERE merchant_id = $1 AND created_at > '2024-01-01'` will only scan January's partition (50M rows) instead of 365M rows. Partition pruning is automatic when the partition key is in the WHERE clause.

### Audit Logs — List Partitioning by Tenant + Range by Date

For large enterprise tenants, additional sub-partitioning by tenant_id:

```sql
CREATE TABLE audit_logs (
    id         UUID NOT NULL,
    tenant_id  VARCHAR(50) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    ...
) PARTITION BY LIST (tenant_id);

-- Per-tenant partitions further range-partitioned by date
CREATE TABLE audit_logs_enterprise_tenant PARTITION OF audit_logs
    FOR VALUES IN ('enterprise-tenant-id')
    PARTITION BY RANGE (created_at);
```

## 3. Index Strategy

### Payment Service Indexes

```sql
-- Composite index: most common query pattern
-- "Get all payments for merchant X in status Y"
CREATE INDEX CONCURRENTLY ix_payments_merchant_status 
    ON payments (merchant_id, status)
    WHERE status NOT IN ('SETTLED', 'REFUNDED');  -- Partial index: exclude terminal states

-- Idempotency check (unique constraint)
CREATE UNIQUE INDEX uq_payment_idempotency 
    ON payments (tenant_id, merchant_id, idempotency_key);

-- Gateway reconciliation lookup
CREATE INDEX ix_payments_gateway_id 
    ON payments (gateway, gateway_payment_id)
    WHERE gateway_payment_id IS NOT NULL;

-- Card fingerprint for velocity checks (fraud detection)
CREATE INDEX ix_payments_card_fingerprint 
    ON payments (card_fingerprint, created_at)
    WHERE card_fingerprint IS NOT NULL;

-- Outbox: fetch unpublished events (CDC polling)
CREATE INDEX ix_outbox_unpublished 
    ON outbox_events (published, created_at)
    WHERE published = 0;
```

### Why CONCURRENTLY?
`CREATE INDEX CONCURRENTLY` builds the index without holding a table lock. On a live payments table, a regular `CREATE INDEX` would block writes for hours. `CONCURRENTLY` takes slightly longer but doesn't impact production traffic.

## 4. Sharding Strategy

### When to Shard
Sharding is NOT needed initially. Aurora PostgreSQL handles 1M transactions/day on a single writer with 5 read replicas. Sharding adds massive operational complexity.

**Trigger for sharding**: When the primary writer exceeds 80% CPU sustained for 30+ minutes AND vertical scaling is no longer viable.

### Sharding Approach: Tenant-Based
```
shard_id = hash(tenant_id) % NUM_SHARDS
```

- All data for a tenant lives on one shard → no cross-shard joins for merchant queries
- Shards are Aurora clusters — each with their own writer and replicas
- Application-level routing: `ShardRouter.get_connection(tenant_id)` returns the right shard

### Anti-Pattern We Avoid: Range Sharding by ID
Range sharding on UUID or sequential ID creates hot shards (newest data always hits one shard). Tenant-based hash sharding distributes writes evenly.

## 5. Archival Strategy

### Tiered Storage for Cost Optimization

| Age | Storage | Access Pattern | Cost |
|-----|---------|---------------|------|
| 0-6 months | Aurora PostgreSQL (hot) | Real-time queries | High |
| 6-18 months | Aurora PostgreSQL (warm, smaller instance) | Occasional reporting | Medium |
| 18 months - 7 years | S3 + Athena | Compliance queries only | Very Low |
| > 7 years | S3 Glacier Deep Archive | Legal hold only | Minimal |

### Archival Process
1. Daily Lambda function moves rows older than 6 months to S3 as Parquet files
2. Parquet files are queryable via Amazon Athena (SQL over S3)
3. For audit purposes: data is never deleted — just moved to cheaper storage
4. S3 Glacier Deep Archive costs ~$0.00099/GB/month vs Aurora ~$0.10/GB/month
   - 100GB of payments data: $0.10 vs $10 — 100x cheaper for cold data
