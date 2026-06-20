# ADR-006: Kubernetes on AWS EKS

**Status**: Accepted  
**Date**: 2024-01-15

---

## Context

Services must be deployed across multiple availability zones for 99.99% availability, with auto-scaling and zero-downtime deployments. Evaluated: ECS Fargate, Kubernetes (EKS), Nomad, bare EC2.

---

## Decision

**Kubernetes 1.29** on **AWS EKS** with Karpenter for node auto-scaling.

---

## Rationale

### Why NOT ECS Fargate

ECS is simpler but limited: no pod disruption budgets, limited scheduling control, no operator pattern for stateful workloads, weaker ecosystem for observability integration. ECS doesn't support Istio service mesh — we lose mTLS, traffic management, and fine-grained observability.

### Kubernetes Advantages

**Pod Disruption Budgets**: Guarantee that during a rolling deployment, at least N-1 Payment Service pods remain running. On ECS, you control task replacement but with less granularity.

**HPA + KEDA**: Horizontal Pod Autoscaler scales on CPU/memory. KEDA extends this to Kafka consumer lag — when the payment.events topic lag grows, KEDA adds consumer pods automatically. This is exactly what we need for burst traffic.

**Namespace isolation**: Multi-tenancy at the infrastructure level. Each major tenant group gets a namespace with resource quotas and network policies.

**Karpenter**: Provisions the cheapest EC2 instances that satisfy pod requirements. Automatically selects Spot instances for non-critical workloads (Audit, Notification), saving ~60% on compute costs.

### EKS Advantages

- Managed control plane (SLA 99.95%)
- Native AWS IAM integration via IRSA (IAM Roles for Service Accounts)
- EKS Add-ons: CoreDNS, kube-proxy, VPC CNI managed by AWS
- AWS Load Balancer Controller for ALB/NLB integration

---

## Consequences

- **Positive**: Auto-scaling, rolling deployments, PDB guarantees, Istio support, KEDA for Kafka-driven scaling
- **Negative**: Kubernetes learning curve, complex RBAC, etcd operational risk (mitigated by EKS managed control plane)
- **Mitigation**: Platform team owns K8s operations; product teams deploy via Helm charts with guardrails
