# Architecture Diagrams

## 1. High-Level System Architecture

```mermaid
graph TB
    subgraph "External"
        MC[Merchant Client<br/>Web/Mobile/SDK]
        GW1[Stripe Gateway]
        GW2[Adyen Gateway]
        GW3[Braintree Gateway]
        BANK[Settlement Banks]
    end

    subgraph "Edge Layer"
        CF[CloudFront CDN<br/>WAF + DDoS Protection]
        ALB[Application Load Balancer<br/>SSL Termination]
    end

    subgraph "API Gateway Service"
        APIGW[API Gateway<br/>Auth · Rate Limit · Route]
    end

    subgraph "Core Services — Kubernetes EKS"
        MS[Merchant Service<br/>Multi-tenant Management]
        PS[Payment Service<br/>Orchestration Engine]
        SS[Settlement Service<br/>Fund Movement]
        RS[Reconciliation Service<br/>Ledger Balancing]
        NS[Notification Service<br/>Webhooks · Email · SMS]
        AS[Audit Service<br/>Immutable Event Log]
        AI[AI Ops Service<br/>LangGraph · RAG]
    end

    subgraph "Data Layer"
        PG_M[(PostgreSQL<br/>Merchant DB)]
        PG_P[(PostgreSQL<br/>Payment DB)]
        PG_S[(PostgreSQL<br/>Settlement DB)]
        REDIS[(Redis Cluster<br/>Cache · Lock · Rate Limit)]
    end

    subgraph "Messaging — AWS MSK Kafka"
        K1[payment.events]
        K2[settlement.events]
        K3[notification.events]
        K4[audit.events]
        DLQ[Dead Letter Topics]
    end

    subgraph "Observability"
        PROM[Prometheus]
        GRAF[Grafana]
        JAG[Jaeger]
        ELK[OpenSearch<br/>Log Aggregation]
    end

    MC --> CF --> ALB --> APIGW
    APIGW --> MS & PS
    PS --> GW1 & GW2 & GW3
    SS --> BANK

    PS --> K1
    K1 --> SS & NS & AS & AI
    SS --> K2
    K2 --> RS & AS
    NS --> K3
    RS --> K4

    MS --- PG_M
    PS --- PG_P & REDIS
    SS --- PG_S
    APIGW --- REDIS

    PS & SS & RS -.->|metrics/traces| PROM & JAG
    PROM --> GRAF
```

## 2. Payment Flow — Sequence Diagram

```mermaid
sequenceDiagram
    actor Merchant
    participant APIGW as API Gateway
    participant Redis
    participant PS as Payment Service
    participant DB as Payment DB
    participant Router as Gateway Router
    participant Stripe as Stripe Gateway
    participant Kafka
    participant NS as Notification Service
    participant AS as Audit Service

    Merchant->>APIGW: POST /v1/payments<br/>{idempotency_key, amount, card}
    APIGW->>Redis: CHECK idempotency_key
    alt Already processed
        Redis-->>APIGW: cached response
        APIGW-->>Merchant: 200 OK (cached)
    end
    APIGW->>APIGW: Validate JWT + Rate Limit
    APIGW->>PS: Route payment request

    PS->>DB: BEGIN TRANSACTION
    PS->>DB: INSERT payment (status=INITIATING)
    PS->>DB: INSERT outbox_event
    PS->>DB: COMMIT
    PS->>Redis: SET idempotency_key (NX, TTL=24h)

    PS->>Router: Select optimal gateway
    Router->>Router: Check health scores,<br/>acceptance rates, cost

    PS->>Stripe: POST /charges<br/>(tokenized card data)
    Stripe-->>PS: {status: succeeded, charge_id}

    PS->>DB: UPDATE payment status=AUTHORIZED
    PS->>DB: INSERT outbox_event(PAYMENT_AUTHORIZED)

    Note over PS,Kafka: Debezium CDC reads outbox → Kafka
    Kafka-->>NS: payment.events (PAYMENT_AUTHORIZED)
    Kafka-->>AS: payment.events (PAYMENT_AUTHORIZED)

    NS->>Merchant: Webhook POST /merchant/webhook
    AS->>DB: INSERT audit_log (immutable)

    PS-->>APIGW: 201 Created {payment_id, status}
    APIGW->>Redis: CACHE response (idempotency_key)
    APIGW-->>Merchant: 201 Created {payment_id}
```

## 3. Saga Pattern — Distributed Payment Transaction

```mermaid
sequenceDiagram
    participant OS as Order Service<br/>(External)
    participant PS as Payment Service<br/>(Saga Orchestrator)
    participant FS as Fraud Service
    participant GW as Gateway
    participant SS as Settlement Service
    participant Kafka

    OS->>PS: InitiatePayment(saga_id)
    PS->>Kafka: PUBLISH SagaStarted

    PS->>FS: CheckFraud(payment_id)
    alt Fraud Detected
        FS-->>PS: FRAUD_DETECTED
        PS->>Kafka: PUBLISH PaymentFraudRejected
        PS-->>OS: REJECTED (compensating)
    else Clean
        FS-->>PS: CLEAN
        PS->>GW: AuthorizePayment
        alt Authorization Failed
            GW-->>PS: DECLINED
            PS->>Kafka: PUBLISH PaymentDeclined
            Note over PS: No compensation needed<br/>(no state changed)
            PS-->>OS: DECLINED
        else Authorized
            GW-->>PS: AUTHORIZED {charge_id}
            PS->>Kafka: PUBLISH PaymentAuthorized
            PS->>SS: InitiateSettlement
            alt Settlement Failed
                SS-->>PS: SETTLEMENT_FAILED
                PS->>GW: VoidAuthorization (compensate)
                GW-->>PS: VOIDED
                PS->>Kafka: PUBLISH PaymentVoided
                PS-->>OS: FAILED (compensated)
            else Settled
                SS-->>PS: SETTLED
                PS->>Kafka: PUBLISH PaymentCompleted
                PS-->>OS: SUCCESS
            end
        end
    end
```

## 4. Outbox Pattern — Guaranteed Event Delivery

```mermaid
flowchart LR
    subgraph "Payment Service"
        BL[Business Logic]
        TX[(DB Transaction)]
        OT[(outbox_events table)]
    end

    subgraph "CDC Pipeline"
        DBZ[Debezium<br/>Kafka Connect]
    end

    subgraph "Kafka"
        TP[payment.events<br/>topic]
        DLQ[payment.events.DLQ]
    end

    subgraph "Consumers"
        NS[Notification]
        AS[Audit]
        SS[Settlement]
    end

    BL -->|"Atomic write\n(single transaction)"| TX
    TX --> OT
    OT -->|"CDC: row insert trigger"| DBZ
    DBZ -->|"Exactly-once\nwith transactions"| TP
    TP --> NS & AS & SS
    NS & AS & SS -->|"Failed after N retries"| DLQ
```

## 5. Multi-Tenant Architecture

```mermaid
graph TB
    subgraph "Request Path"
        JWT[JWT Token<br/>contains tenant_id]
        MW[Tenant Middleware<br/>Extracts + Validates]
        CTX[Request Context<br/>tenant_id propagated]
    end

    subgraph "Data Isolation"
        RLS[PostgreSQL RLS<br/>Row Level Security]
        SCHEMA[Schema-per-tenant<br/>Large Enterprise Tenants]
        SHARD[Database Sharding<br/>tenant_id % N shards]
    end

    subgraph "Rate Limiting"
        RL_BASIC[Basic Plan<br/>100 req/min]
        RL_PRO[Pro Plan<br/>1,000 req/min]
        RL_ENT[Enterprise Plan<br/>10,000 req/min]
    end

    JWT --> MW --> CTX
    CTX --> RLS
    CTX -->|"Enterprise tenants"| SCHEMA
    CTX -->|"Tenant hashing"| SHARD
    CTX --> RL_BASIC & RL_PRO & RL_ENT
```

## 6. Deployment Architecture — AWS

```mermaid
graph TB
    subgraph "AWS Region: us-east-1"
        subgraph "AZ-1: us-east-1a"
            EKS_A[EKS Worker Nodes<br/>m5.2xlarge × 10]
            RDS_A[(Aurora Primary<br/>r6g.4xlarge)]
            REDIS_A[(ElastiCache<br/>Primary Shard)]
            MSK_A[MSK Broker-1]
        end

        subgraph "AZ-2: us-east-1b"
            EKS_B[EKS Worker Nodes<br/>m5.2xlarge × 10]
            RDS_B[(Aurora Replica<br/>r6g.4xlarge)]
            REDIS_B[(ElastiCache<br/>Replica Shard)]
            MSK_B[MSK Broker-2]
        end

        subgraph "AZ-3: us-east-1c"
            EKS_C[EKS Worker Nodes<br/>m5.2xlarge × 5]
            RDS_C[(Aurora Replica<br/>r6g.2xlarge)]
            REDIS_C[(ElastiCache<br/>Replica Shard)]
            MSK_C[MSK Broker-3]
        end

        EKS_CTRL[EKS Control Plane<br/>Managed by AWS]
        S3[(S3: Audit Logs<br/>Settlement Files)]
        SM[Secrets Manager]
        CW[CloudWatch<br/>VPC Flow Logs]
    end

    subgraph "DR Region: us-west-2"
        RDS_DR[(Aurora Global<br/>Standby < 1s lag)]
        EKS_DR[EKS DR Cluster<br/>Cold Standby]
    end

    RDS_A -.->|"Cross-region replication"| RDS_DR
```
