# Security Design
# PCI DSS Level 1 Considerations

## Authentication & Authorization

### OAuth2 + JWT Architecture

```
External Client
    │
    ▼
[Auth Service (Keycloak/Auth0)]
    │  issues JWT (RS256, 1h TTL)
    ▼
[API Gateway]
    │  validates JWT signature (public key)
    │  extracts tenant_id, merchant_id, scopes
    │  forwards enriched request headers
    ▼
[Downstream Services]
    │  trust headers from API Gateway (mTLS ensures header integrity)
    │  check scopes for authorization
```

### JWT Claims Structure

```json
{
  "iss": "https://auth.payment-platform.com",
  "sub": "merchant:uuid-here",
  "aud": ["payment-api"],
  "exp": 1705340400,
  "iat": 1705336800,
  "tenant_id": "tenant-xyz",
  "merchant_id": "uuid-here",
  "plan": "pro",
  "scopes": ["payments:write", "refunds:write", "settlements:read"],
  "jti": "unique-token-id-for-revocation"
}
```

### API Key Design

```
Raw key format: pk_live_[48 random chars]  (Stripe-style)
Storage: SHA-256(raw_key) stored in DB — never the raw key
Lookup: client sends raw key → we hash it → look up hash in DB
Rotation: create new key, grace period 72h, revoke old key
Scoping: each key has explicit scopes, principle of least privilege
```

## PCI DSS Considerations

### Cardholder Data Environment (CDE)

**What we store**: NOTHING. Zero cardholder data at rest.

| Data Type | PCI Classification | Our Approach |
|-----------|-------------------|--------------|
| PAN (card number) | Sensitive | Never stored. Tokenized by payment gateway on first touch. |
| CVV | Sensitive | Never stored (PCI prohibits it). |
| Card holder name | Cardholder data | Stored only as part of tokenized payment method. |
| Expiry date | Cardholder data | Stored encrypted for display only. |
| Card last 4 digits | Not sensitive | Stored in plaintext for UX. |
| Card fingerprint | Not sensitive | SHA-256 of PAN for velocity checks. |

**Tokenization flow**:
1. Client sends card data to payment gateway's JavaScript library (Stripe.js/Adyen Web)
2. Gateway returns a token (e.g., `pm_xxx`) — card data never touches our servers
3. We pass the token to the gateway for authorization
4. Result: our system is NOT in the CDE for card data

### Encryption

**At Rest**:
- Aurora: AES-256 via AWS KMS (separate key per service database)
- S3 (audit logs, settlement files): AES-256 with KMS
- ElastiCache: Encryption at rest enabled
- EBS volumes: Encrypted
- Secrets Manager: KMS-encrypted

**In Transit**:
- All external traffic: TLS 1.3 minimum (TLS 1.0/1.1 disabled)
- Internal service-to-service: mTLS via Istio (cert rotation every 24h)
- Database connections: TLS required (ssl_mode=require)
- Kafka: TLS for broker connections

### Secrets Management

```
Secret lifecycle:
1. Generated in AWS Secrets Manager
2. Injected into pods via Kubernetes ExternalSecrets Operator
3. Mounted as env vars (NOT as files — files can be leaked in logs)
4. Rotation: Secrets Manager rotates DB passwords every 30 days
5. Zero secrets in code, config files, or environment variable defaults

Secret categories:
- Database credentials: Secrets Manager → ExternalSecrets → Pod env var
- API keys (Stripe, Adyen): Secrets Manager → ExternalSecrets → Pod env var
- JWT signing keys: Secrets Manager → rotated every 90 days
- Internal mTLS certs: Istio CA → auto-rotated every 24h
```

### Network Security

```
Ingress path:
Internet → CloudFront (WAF + DDoS) → ALB (SSL termination) → API Gateway → Services

No direct service exposure to internet.
Database subnet has no NAT gateway → no egress to internet.
Security groups: least privilege, no "allow all" rules.

WAF rules:
- Rate limit: 10,000 req/5min per IP
- Block: SQL injection patterns
- Block: Common attack signatures (OWASP core rule set)
- Allow: Payment processor IPs for callbacks
```

## Audit Logging

Every significant action produces an audit log:
- Payment state transitions
- API key creation/revocation
- Merchant configuration changes
- User authentication events
- Admin actions

Audit logs are:
- Immutable (PostgreSQL trigger prevents UPDATE/DELETE)
- Signed (HMAC on each record to detect tampering)
- Retained 7 years (regulatory requirement)
- Searchable via Audit Service API
