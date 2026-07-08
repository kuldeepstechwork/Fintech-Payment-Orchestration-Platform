# Istio mTLS Operational Runbook — Payment Orchestration Platform

**Audience:** Platform Engineering, Security Operations  
**Scope:** `payment-platform` Kubernetes namespace  
**Last Updated:** 2024-06-20  
**PCI DSS Relevance:** Requirement 4.2 (encrypt PAN in transit), Requirement 1.3 (restrict network access)

---

## 1. Architecture Overview

All inter-service communication within the `payment-platform` namespace is encrypted and mutually authenticated using Istio mTLS. Each pod runs an Envoy sidecar proxy injected by Istio. Certificates are issued by Istio's built-in CA (istiod) using the SPIFFE standard.

```
[api-gateway pod]                    [payment-service pod]
  [app container]                      [app container]
  [envoy sidecar] <-- mTLS tunnel --> [envoy sidecar]
       |                                     |
    SPIFFE cert:                         SPIFFE cert:
    .../sa/api-gateway                   .../sa/payment-service
```

**Three-layer configuration:**

| File | Purpose |
|------|---------|
| `peer-authentication.yaml` | Enforces STRICT mTLS namespace-wide. Rejects plain HTTP between sidecars. |
| `authorization-policies.yaml` | Service-to-service allow-list using SPIFFE identities. Default-deny. |
| `destination-rules.yaml` | Configures `ISTIO_MUTUAL` TLS mode, connection pooling, and outlier detection per service. |

**Certificate lifecycle:** Certificates are rotated every 24 hours by istiod. The default workload cert TTL is 24h; this is configurable via the `meshConfig.defaultConfig.proxyMetadata.SECRET_TTL` field.

---

## 2. Verifying mTLS is Enforced

### 2.1 Check PeerAuthentication policy

```bash
kubectl get peerauthentication -n payment-platform
# Expected output:
# NAME                    MODE     AGE
# default                 STRICT   5d
# allow-external-egress   ...      5d
```

### 2.2 Confirm DestinationRules are applied

```bash
kubectl get destinationrule -n payment-platform
# Should list all 7 services with ISTIO_MUTUAL mode
```

### 2.3 Verify mTLS is active between two specific pods

```bash
# Check mTLS status using istioctl
istioctl x check-inject -n payment-platform

# Verify connection between api-gateway and payment-service
istioctl authn tls-check \
  $(kubectl get pod -n payment-platform -l app=api-gateway -o jsonpath='{.items[0].metadata.name}') \
  payment-service.payment-platform.svc.cluster.local \
  -n payment-platform
# Expected: STATUS=OK, SERVER=mTLS, CLIENT=mTLS
```

### 2.4 Inspect a certificate in a running pod

```bash
# Get the certificate chain from the Envoy sidecar
kubectl exec -n payment-platform \
  $(kubectl get pod -n payment-platform -l app=payment-service -o jsonpath='{.items[0].metadata.name}') \
  -c istio-proxy -- \
  openssl s_client -connect payment-service:8081 -showcerts 2>/dev/null | \
  openssl x509 -noout -text | grep -E "Subject:|Issuer:|Not After"
```

### 2.5 Confirm plain-text connections are rejected

```bash
# This should fail with a connection reset (mTLS enforced)
kubectl run test-curl --image=curlimages/curl --restart=Never -n payment-platform -- \
  curl -v http://payment-service:8081/health
# Expected: connection refused or reset — sidecar rejects unencrypted traffic
kubectl delete pod test-curl -n payment-platform
```

---

## 3. Certificate Rotation Procedure

Istio rotates workload certificates automatically every 24 hours. No manual intervention is normally required. For emergency rotation (e.g., after a private key compromise):

### 3.1 Rotate all workload certificates immediately

```bash
# Rolling restart forces all pods to get new certificates from istiod
kubectl rollout restart deployment -n payment-platform

# Watch the rollout
kubectl rollout status deployment/payment-service -n payment-platform
kubectl rollout status deployment/api-gateway -n payment-platform
```

### 3.2 Rotate the Istio root CA (major incident only)

This procedure requires a maintenance window. Coordinate with the security team.

```bash
# 1. Back up the current root CA
kubectl get secret istio-ca-secret -n istio-system -o yaml > /tmp/istio-ca-backup.yaml

# 2. Generate new root CA (follow Istio docs for plug-in CA rotation)
# https://istio.io/latest/docs/tasks/security/cert-management/plugin-ca-cert/

# 3. Apply new root certificate
kubectl apply -f new-ca-cert.yaml -n istio-system

# 4. Restart istiod to pick up new CA
kubectl rollout restart deployment/istiod -n istio-system

# 5. Rolling restart all workloads to get new certs
kubectl rollout restart deployment -n payment-platform

# 6. Verify new certificate is in use
istioctl x check-inject -n payment-platform
```

---

## 4. Troubleshooting

### 4.1 Sidecar Injection Not Working

**Symptom:** Pod starts but has only one container (no `istio-proxy`).

```bash
# Check namespace label
kubectl get namespace payment-platform --show-labels
# Must have: istio-injection=enabled

# Fix if missing
kubectl label namespace payment-platform istio-injection=enabled --overwrite

# Check pod annotations (opt-out annotation overrides namespace label)
kubectl get pod <pod-name> -n payment-platform -o jsonpath='{.metadata.annotations}'
# Should NOT have: sidecar.istio.io/inject: "false"

# Force re-injection by rolling the deployment
kubectl rollout restart deployment/<deployment-name> -n payment-platform
```

### 4.2 CrashLoopBackOff After mTLS Enforcement

**Symptom:** Pods enter CrashLoopBackOff after applying STRICT PeerAuthentication.

**Root cause:** Usually a readiness/liveness probe using plain HTTP that the sidecar is now rejecting.

```bash
# Check pod events
kubectl describe pod <pod-name> -n payment-platform

# Inspect sidecar logs for connection rejection
kubectl logs <pod-name> -n payment-platform -c istio-proxy | grep -i "denied\|error\|failed"

# Fix: Update health check probes to use HTTPS or configure Istio to rewrite probes
# In the pod spec, add annotation:
# sidecar.istio.io/rewriteAppHTTPProbers: "true"
```

**Fix via deployment annotation:**

```yaml
spec:
  template:
    metadata:
      annotations:
        sidecar.istio.io/rewriteAppHTTPProbers: "true"
```

### 4.3 503 Errors Between Services

```bash
# Check AuthorizationPolicy denials
kubectl logs <pod-name> -n payment-platform -c istio-proxy | grep "RBAC: access denied"

# Inspect Envoy access log for the calling service
istioctl dashboard envoy \
  $(kubectl get pod -n payment-platform -l app=api-gateway -o jsonpath='{.items[0].metadata.name}').payment-platform

# Temporarily count connections
kubectl exec -n payment-platform <pod> -c istio-proxy -- \
  pilot-agent request GET stats | grep upstream_cx
```

---

## 5. Adding a New Service to the Mesh

Follow this checklist when onboarding a new microservice:

1. **Ensure the namespace label is set** (inherited automatically if already present):
   ```bash
   kubectl get namespace payment-platform --show-labels | grep istio-injection
   ```

2. **Add a ServiceAccount** for the new service (required for SPIFFE identity):
   ```bash
   kubectl create serviceaccount <service-name> -n payment-platform
   ```

3. **Add an AuthorizationPolicy** in `authorization-policies.yaml` defining which services may call it.

4. **Add a DestinationRule** in `destination-rules.yaml` with `ISTIO_MUTUAL` and appropriate connection pool settings.

5. **Label the deployment** with `app: <service-name>` so policies can select it.

6. **Verify injection** after deployment:
   ```bash
   kubectl get pod -n payment-platform -l app=<service-name> -o jsonpath='{.items[0].spec.containers[*].name}'
   # Should include: istio-proxy
   ```

7. **Test connectivity** using `istioctl authn tls-check` as shown in Section 2.3.

---

## 6. Temporarily Disabling mTLS for Debugging

**Warning:** This disables encryption and authentication. Only use in non-production environments or under a change control for a time-limited maintenance window. Never in the PCI CDE.

### Switch to PERMISSIVE mode

```bash
# Apply PERMISSIVE mode patch (allows both mTLS and plaintext)
kubectl patch peerauthentication default -n payment-platform \
  --type=merge -p '{"spec":{"mtls":{"mode":"PERMISSIVE"}}}'

# Verify
kubectl get peerauthentication default -n payment-platform -o jsonpath='{.spec.mtls.mode}'
```

### Re-enable STRICT mode

```bash
kubectl patch peerauthentication default -n payment-platform \
  --type=merge -p '{"spec":{"mtls":{"mode":"STRICT"}}}'

# Confirm
istioctl authn tls-check \
  $(kubectl get pod -n payment-platform -l app=api-gateway -o jsonpath='{.items[0].metadata.name}') \
  payment-service.payment-platform.svc.cluster.local -n payment-platform
```

Always re-enable STRICT mode and confirm before closing the maintenance window. Log the change in the security audit trail.

---

## 7. Monitoring: Istio Metrics in Prometheus

Key metrics to watch. These are available in the `payment-platform` Prometheus namespace.

| Metric | Alert Threshold | Meaning |
|--------|----------------|---------|
| `istio_requests_total{response_code="403"}` | > 10/min | AuthorizationPolicy denials — possible misconfiguration or attack |
| `istio_requests_total{response_code="503"}` | > 1% of traffic | mTLS handshake failures or circuit breaker open |
| `envoy_cluster_ssl_handshake_error` | Any non-zero | TLS negotiation failing — cert issue |
| `pilot_xds_push_errors` | Any non-zero | Istiod failing to push config to proxies |
| `citadel_server_csr_count` | Sudden spike | Mass cert rotation in progress |
| `pilot_conflict_inbound_listener` | Any non-zero | Port conflict in service mesh config |

**Prometheus queries:**

```promql
# mTLS failure rate per service
rate(istio_requests_total{destination_service_namespace="payment-platform", response_code=~"5.."}[5m])

# AuthorizationPolicy denial rate
rate(istio_requests_total{response_flags="UAEX", destination_service_namespace="payment-platform"}[5m])

# Certificate expiry check (certificates expiring within 1 hour)
envoy_server_days_until_first_cert_expiring < 0.04
```

---

## 8. Incident Response for mTLS Failures

### P1: Services Cannot Communicate (All Traffic Failing)

1. **Assess scope:** `kubectl get pods -n payment-platform` — check for CrashLoopBackOff.
2. **Check istiod health:** `kubectl get pods -n istio-system` — if istiod is down, certs cannot be renewed.
3. **Immediate mitigation:** Switch to PERMISSIVE mode (Section 6) to restore traffic while investigating.
4. **Root cause:** `kubectl logs -n istio-system deployment/istiod | tail -200`
5. **Fix istiod:** `kubectl rollout restart deployment/istiod -n istio-system`
6. **Re-enable STRICT:** Once istiod is healthy and all pods have received new certs (allow 2-3 min).
7. **Post-incident:** Document timeline, root cause, and time spent in PERMISSIVE mode in the security incident log.

### P2: Specific Service Pair Failing (AuthorizationPolicy Denial)

1. **Identify denied traffic:** Check Envoy access log on the destination pod for `RBAC: access denied`.
2. **Check policy:** `kubectl describe authorizationpolicy -n payment-platform` — verify source principal matches.
3. **Common cause:** Service account name mismatch. Verify `kubectl get serviceaccount -n payment-platform`.
4. **Fix:** Update `authorization-policies.yaml` and apply: `kubectl apply -f authorization-policies.yaml`.
5. **Verify:** Re-run `istioctl authn tls-check` and confirm 200 responses between services.

### P3: Certificate Expiry Warning

1. **Check cert TTL:** `istioctl proxy-config secret <pod-name> -n payment-platform`
2. **Force renewal:** Rolling restart: `kubectl rollout restart deployment/<service> -n payment-platform`
3. **If istiod cert expired:** Follow Section 3.2 (root CA rotation).
4. **Alert SLA:** Certificate expiry warnings must be resolved within 4 hours.
