# Cost Optimization Analysis
# AWS Cost Estimates

## Scenario 1: 10,000 Transactions/Day

**Profile**: Small merchant, MVP stage

| Service | Configuration | Monthly Cost |
|---------|--------------|-------------|
| EKS Control Plane | 1 cluster | $73 |
| EC2 Worker Nodes | 3× t3.medium (On-Demand) | $96 |
| Aurora PostgreSQL | db.t4g.medium, 1 writer | $55 |
| ElastiCache Redis | cache.t4g.small, 1 node | $25 |
| MSK Kafka | kafka.t3.small, 2 brokers | $58 |
| Data Transfer | ~10GB/month | $9 |
| S3 (audit logs) | ~5GB | $1 |
| CloudWatch Logs | ~10GB | $5 |
| **Total** | | **~$322/month** |
| Cost per transaction | | $0.032 |

**Optimizations at this scale**:
- Use Fargate profiles for small workloads (no idle EC2 cost)
- Single-AZ for non-critical services (dev environment)
- MSK Express clusters (serverless Kafka)

---

## Scenario 2: 100,000 Transactions/Day

**Profile**: Growing merchant, production-ready

| Service | Configuration | Monthly Cost |
|---------|--------------|-------------|
| EKS Control Plane | 1 cluster | $73 |
| EC2 Worker Nodes | 6× m5.xlarge (70% Spot) | $380 |
| Aurora PostgreSQL | db.r6g.2xlarge, 1W + 2R | $780 |
| ElastiCache Redis | cache.r6g.large, 2-node cluster | $280 |
| MSK Kafka | kafka.m5.large, 3 brokers | $420 |
| NAT Gateway | 100GB/month data | $45 |
| ALB | ~100M requests/month | $25 |
| Data Transfer | ~100GB/month | $9 |
| S3 + Glacier | ~50GB | $5 |
| Secrets Manager | ~50 secrets | $24 |
| CloudWatch | ~100GB logs | $50 |
| **Total** | | **~$2,091/month** |
| Cost per transaction | | $0.021 |

**Optimizations**:
- 70% Spot instances for background services (60% savings)
- Reserved instances for Aurora (30-40% savings with 1-year commitment)
- S3 Intelligent Tiering for audit logs

---

## Scenario 3: 1,000,000 Transactions/Day

**Profile**: High-volume production

| Service | Configuration | Monthly Cost |
|---------|--------------|-------------|
| EKS Control Plane | 1 cluster | $73 |
| EC2 Worker Nodes | 30× m5.2xlarge (50% Spot) | $4,200 |
| Aurora PostgreSQL | db.r6g.4xlarge, 1W + 5R | $4,800 |
| Aurora Global DB | us-west-2 DR replica | $2,400 |
| ElastiCache Redis | cache.r6g.xlarge, 6-shard cluster | $1,800 |
| MSK Kafka | kafka.m5.2xlarge, 6 brokers | $2,800 |
| CloudFront | 1TB/month data | $85 |
| WAF | 1M requests/month | $5 |
| NAT Gateway | 1TB/month | $450 |
| ALB | 1B requests/month | $250 |
| Data Transfer | ~1TB/month | $90 |
| S3 + Glacier (7yr retention) | ~500GB | $12 |
| Secrets Manager | ~100 secrets | $48 |
| CloudWatch + OpenSearch | ~1TB logs | $500 |
| **Total** | | **~$17,513/month** |
| Cost per transaction | | $0.000584 ($0.06 cents) |

---

## Cost Optimization Recommendations

### 1. Spot Instance Strategy (Save 40-60%)
- Background services (settlement, reconciliation, notification): 100% Spot
- API gateway, payment service: 70% Spot, 30% On-Demand for baseline
- Use Karpenter's consolidation feature to right-size instances
- Saving: ~$4,000/month at 1M scale

### 2. Aurora Serverless v2 for Variable Workloads (Save 20-30%)
- Aurora Serverless scales to 0 ACUs (0 cost) during off-hours
- At 1M transactions/day with strong diurnal patterns (10x day vs night):
  - Savings: ~$1,500/month

### 3. Kafka Tiered Storage (Save ~$1,500/month)
- Enable MSK Tiered Storage: hot data on EBS, cold data on S3
- 1-year data retention: EBS cost = $0.10/GB/month, S3 = $0.023/GB/month
- 4TB of old Kafka data: $400/mo (S3) vs $1,740/mo (EBS) → save $1,340/mo

### 4. Reserved Instances (Save 30-40%)
- 1-year Reserved for Aurora: ~$1,900/month savings
- 1-year Reserved for ElastiCache: ~$720/month savings

### 5. Intelligent Tiering for Audit Logs (Save ~$200/month)
- S3 Intelligent Tiering automatically moves infrequently accessed objects to cheaper tiers
- No retrieval fee for Frequent/Infrequent tiers

### Total Optimization Potential at 1M scale
Current: $17,513/month
Optimized: ~$10,000/month (43% savings)
Annual savings: ~$90,000
