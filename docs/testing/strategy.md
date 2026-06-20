# Testing Strategy — Fintech Payment Orchestration Platform

> Target: 80%+ unit test coverage, zero financial-logic gaps in integration tests, SLA verified under load.

---

## 1. Test Pyramid

```
         ┌─────────────┐
         │  Chaos Tests │  ← Failure injection (Chaos Toolkit)
         │    5 tests   │
        ─┴─────────────┴─
       ┌───────────────────┐
       │   Load Tests       │  ← Locust, SLA verification
       │   2 scenarios      │
      ─┴───────────────────┴─
     ┌─────────────────────────┐
     │   Contract Tests         │  ← Pact, consumer-driven
     │   8 consumer contracts   │
    ─┴─────────────────────────┴─
   ┌───────────────────────────────┐
   │     Integration Tests          │  ← Real Postgres, Redis, Kafka
   │     ~40 tests                  │
  ─┴───────────────────────────────┴─
 ┌─────────────────────────────────────┐
 │           Unit Tests                 │  ← Pure functions, mocked deps
 │           ~200 tests, 80%+ coverage  │
 └─────────────────────────────────────┘
```

---

## 2. Unit Tests

### 2.1 What to Unit Test

Unit tests should cover logic that doesn't need I/O:
- Domain model (state machine transitions)
- Business rules (routing score calculation, fee calculation)
- Utility functions (idempotency key validation, HMAC generation)
- Value objects (Money validation, currency whitelist)

### 2.2 Payment Aggregate Tests

```python
# tests/unit/test_payment_aggregate.py
class TestPaymentAggregate:

    def test_valid_transition_initiating_to_pending(self):
        payment = PaymentAggregate.create(amount=1000, currency="USD", ...)
        assert payment.status == PaymentStatus.INITIATING
        payment.transition_to(PaymentStatus.PENDING)
        assert payment.status == PaymentStatus.PENDING

    def test_invalid_transition_raises_error(self):
        payment = PaymentAggregate.create(...)
        payment.transition_to(PaymentStatus.PENDING)
        payment.transition_to(PaymentStatus.CAPTURED)
        with pytest.raises(InvalidStateTransitionError):
            payment.transition_to(PaymentStatus.INITIATING)  # Can't go backwards

    def test_terminal_state_rejects_all_transitions(self):
        payment = PaymentAggregate.create(...)
        payment.transition_to(PaymentStatus.FAILED)
        for status in PaymentStatus:
            with pytest.raises(InvalidStateTransitionError):
                payment.transition_to(status)

    def test_version_increments_on_transition(self):
        payment = PaymentAggregate.create(...)
        assert payment.version == 1
        payment.transition_to(PaymentStatus.PENDING)
        assert payment.version == 2
        payment.transition_to(PaymentStatus.AUTHORIZED)
        assert payment.version == 3

    def test_domain_events_emitted_on_transition(self):
        payment = PaymentAggregate.create(...)
        payment.transition_to(PaymentStatus.PENDING)
        events = payment.collect_events()
        assert len(events) == 2  # initiated + pending
        assert events[0].event_type == "payment.initiated"
        assert events[1].event_type == "payment.pending"

    def test_collect_events_clears_pending_list(self):
        payment = PaymentAggregate.create(...)
        payment.transition_to(PaymentStatus.PENDING)
        events1 = payment.collect_events()
        events2 = payment.collect_events()
        assert len(events1) == 2
        assert len(events2) == 0  # Cleared after first collect
```

### 2.3 Gateway Router Tests

```python
# tests/unit/test_gateway_router.py
class TestGatewayRouter:

    def test_selects_highest_scored_gateway(self):
        # Stripe: acceptance=0.95, Adyen: acceptance=0.88
        gateway = router.select_gateway(amount=1000, currency="USD")
        assert gateway == "stripe"

    def test_excludes_specified_gateways(self):
        gateway = router.select_gateway(exclude=["stripe", "adyen"])
        assert gateway == "braintree"

    def test_raises_when_no_gateways_available(self):
        with pytest.raises(NoGatewayAvailableError):
            router.select_gateway(exclude=["stripe", "adyen", "braintree"])

    def test_open_circuit_gives_zero_health_score(self):
        with mock_circuit_breaker_state("stripe", state="OPEN"):
            gateway = router.select_gateway()
            assert gateway != "stripe"  # Adyen wins despite lower acceptance

    def test_cost_score_prefers_cheaper_gateway(self):
        # Setup: identical acceptance/health, Adyen is cheaper
        scores = router._calculate_scores(amount=10000, currency="USD")
        assert scores["adyen"] > scores["stripe"]
```

---

## 3. Integration Tests

Integration tests run against **real infrastructure** (PostgreSQL, Redis, Kafka). Mocks are not used.

> **Why no mocks?** In Q3 2023, mocked DB tests passed while a production migration changed the ON CONFLICT behavior. Real integration caught it; mocks missed it. See [feedback memory].

### 3.1 Test Infrastructure

```yaml
# .github/workflows/ci.yml — service containers
services:
  postgres:
    image: postgres:16
    env:
      POSTGRES_PASSWORD: test
  redis:
    image: redis:7
  kafka:
    image: confluentinc/cp-kafka:7.6.0
    env:
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"
```

### 3.2 Payment Integration Tests

```python
# tests/integration/test_payment_flow.py
@pytest.mark.integration
class TestPaymentFlow:

    async def test_successful_payment_end_to_end(self, client, db, redis):
        """Full payment lifecycle: create → authorize → capture"""
        response = await client.post("/v1/payments", json={
            "amount": 10000,
            "currency": "USD",
            "card_token": "tok_visa"
        }, headers={
            "Authorization": f"Bearer {test_jwt}",
            "Idempotency-Key": str(uuid4())
        })
        assert response.status_code == 201
        payment_id = response.json()["id"]
        assert response.json()["status"] == "CAPTURED"

        # Verify DB state
        payment = await db.get(Payment, payment_id)
        assert payment.status == PaymentStatus.CAPTURED
        assert payment.captured_at is not None

        # Verify outbox event written
        outbox = await db.execute(
            select(OutboxEvent).where(OutboxEvent.payment_id == payment_id)
        )
        events = outbox.scalars().all()
        event_types = [e.event_type for e in events]
        assert "payment.initiated" in event_types
        assert "payment.captured" in event_types

    async def test_idempotency_returns_same_result(self, client):
        """Same idempotency key → same response, no duplicate charge"""
        key = str(uuid4())
        headers = {"Idempotency-Key": key, "Authorization": f"Bearer {test_jwt}"}

        resp1 = await client.post("/v1/payments", json=payment_data, headers=headers)
        resp2 = await client.post("/v1/payments", json=payment_data, headers=headers)

        assert resp1.status_code == 201
        assert resp2.status_code == 201
        assert resp1.json()["id"] == resp2.json()["id"]  # Same payment
        assert resp2.headers.get("X-Idempotency-Replayed") == "true"

        # Verify only ONE payment in DB
        count = await db.scalar(
            select(func.count(Payment.id)).where(Payment.idempotency_key == key)
        )
        assert count == 1

    async def test_concurrent_idempotency_no_duplicate(self, client):
        """Race condition: 10 concurrent requests with same key → 1 payment"""
        key = str(uuid4())
        tasks = [
            client.post("/v1/payments", json=payment_data,
                       headers={"Idempotency-Key": key, "Authorization": f"Bearer {test_jwt}"})
            for _ in range(10)
        ]
        responses = await asyncio.gather(*tasks)
        
        statuses = [r.status_code for r in responses]
        assert statuses.count(201) == 1
        assert all(s in [201, 409] for s in statuses)

    async def test_circuit_breaker_opens_after_failures(self, client, redis):
        """5 gateway failures → circuit opens → 6th request gets fallback gateway"""
        with mock_stripe_returning(status=500):
            for _ in range(5):
                await client.post("/v1/payments", json=payment_data, headers=headers)

        state = await redis.get("cb:state:stripe")
        assert state == "OPEN"

        # 6th request routes to Adyen (fallback)
        with capture_gateway_calls() as calls:
            resp = await client.post("/v1/payments", json=payment_data, headers=headers)
        assert calls[0]["gateway"] == "adyen"

    async def test_tenant_isolation(self, client):
        """Tenant A cannot see Tenant B payments"""
        # Tenant A creates payment
        resp_a = await client.post("/v1/payments", json=payment_data,
                                   headers={"Authorization": f"Bearer {tenant_a_jwt}"})
        payment_id_a = resp_a.json()["id"]

        # Tenant B tries to read Tenant A's payment
        resp_b = await client.get(f"/v1/payments/{payment_id_a}",
                                   headers={"Authorization": f"Bearer {tenant_b_jwt}"})
        assert resp_b.status_code == 404  # Not 403 — don't confirm existence
```

---

## 4. Contract Tests (Pact)

Consumer-driven contract tests ensure services can communicate without deploying all services together.

### 4.1 Consumer: Notification Service

```python
# tests/contract/test_notification_consumer.py
@pytest.fixture
def payment_pact(pact_server):
    return pact_server.given(
        "a payment.captured event exists"
    ).upon_receiving(
        "a payment captured event"
    ).with_request(
        method="GET",
        path="/events/payment.captured",
        headers={"Content-Type": "application/json"}
    ).will_respond_with(
        status=200,
        body={
            "event_type": "payment.captured",
            "payment_id": Like("pay_abc123"),
            "merchant_id": Like("mer_def456"),
            "amount": Like(10000),
            "currency": Term(r'[A-Z]{3}', "USD"),
        }
    )

def test_notification_handles_payment_captured(payment_pact):
    # Consumer test verifies notification service can process the event
    with payment_pact:
        result = NotificationService.process_event(payment_captured_event)
        assert result.webhook_sent == True
```

### 4.2 Contract Verification on Provider Side

```yaml
# .github/workflows/ci.yml
contract-tests:
  steps:
    - name: Publish Pact contracts
      run: pact-broker publish ./pacts --broker-url $PACT_BROKER_URL
      if: github.ref == 'refs/heads/main'

    - name: Verify provider contracts
      run: pytest tests/contract/verify_provider.py
      env:
        PACT_BROKER_URL: ${{ secrets.PACT_BROKER_URL }}
```

---

## 5. Load Tests (Locust)

### 5.1 Load Test Scenarios

```python
# tests/load/locustfile.py
class PaymentUser(HttpUser):
    wait_time = between(0.1, 1.0)

    @task(70)   # 70% of traffic
    def create_payment(self):
        self.client.post("/v1/payments", json={
            "amount": random.randint(100, 100000),
            "currency": "USD",
            "card_token": "tok_visa"
        }, headers={
            "Idempotency-Key": str(uuid4()),
            "Authorization": f"Bearer {TOKEN}"
        })

    @task(20)   # 20% of traffic
    def get_payment(self):
        payment_id = random.choice(self.created_payment_ids)
        self.client.get(f"/v1/payments/{payment_id}",
                       headers={"Authorization": f"Bearer {TOKEN}"})

    @task(5)    # 5% of traffic
    def create_refund(self):
        ...

    @task(5)    # 5% of traffic
    def list_payments(self):
        ...

# SLA verification
@events.quitting.add_listener
def assert_sla(environment, **kwargs):
    stats = environment.runner.stats.total
    p99_ms = stats.get_response_time_percentile(0.99)
    fail_ratio = stats.fail_ratio
    
    assert fail_ratio < 0.001, f"Error rate {fail_ratio:.2%} exceeds 0.1% SLA"
    assert p99_ms < 200, f"P99 latency {p99_ms}ms exceeds 200ms SLA"
```

### 5.2 Load Test Targets

| Test | Duration | Users | Target |
|------|----------|-------|--------|
| Baseline | 5 min | 50 | P99 < 200ms, errors < 0.1% |
| Sustained load | 30 min | 200 | Same SLA maintained |
| Spike test | 5 min | 1000 | Degraded gracefully, no 500s |
| Soak test | 4 hours | 100 | No memory leaks, SLA maintained |

---

## 6. Chaos Tests

Chaos tests verify the system behaves correctly when infrastructure fails. Run monthly in staging.

```python
# tests/chaos/chaos_tests.py

CHAOS_TESTS = [
    {
        "title": "Payment service pod killed — PDB ensures availability",
        "steps": [
            # Verify 4+ pods running
            # Kill 2 pods simultaneously
            # Verify: remaining 4 pods still healthy
            # Verify: PDB prevented killing below minAvailable
            # Verify: payments still process (health check passes)
        ]
    },
    {
        "title": "Primary database failover — Aurora multi-AZ",
        "steps": [
            # Reboot Aurora primary with failover
            # Verify: health check shows degraded during failover
            # Measure: time to recovery < 30 seconds
            # Verify: no payments lost (idempotency key check after recovery)
        ]
    },
    {
        "title": "Stripe gateway down — circuit breaker routes to Adyen",
        "steps": [
            # Block outbound traffic to Stripe API
            # Submit 10 payments
            # Verify: circuit breaker opens after 5 failures
            # Verify: subsequent payments route to Adyen
            # Verify: no 500 errors returned to client
        ]
    },
    {
        "title": "Redis unavailable — idempotency degrades to DB",
        "steps": [
            # Stop Redis
            # Submit payments with duplicate idempotency keys
            # Verify: DB unique constraint catches duplicates
            # Verify: rate limiting disabled (log alert fired)
            # Verify: payments still process
        ]
    }
]
```

---

## 7. Security Testing

| Test Type | Tool | Frequency | What It Catches |
|-----------|------|-----------|-----------------|
| SAST | Bandit | Every PR | Python security anti-patterns |
| Dependency scan | OWASP Dependency Check | Every PR | Known CVEs in dependencies |
| Secret scan | Gitleaks | Every push | Accidentally committed secrets |
| Container scan | Trivy | Every build | OS + package CVEs in images |
| DAST | OWASP ZAP | Weekly (staging) | SQL injection, XSS, auth bypass |
| Penetration test | Manual | Annually | Complex attack chains |

---

## 8. Test Data Management

```python
# tests/fixtures/payment_fixtures.py

@pytest.fixture
async def clean_db(db):
    """Each test gets a clean DB via transaction rollback"""
    async with db.begin():
        yield db
        await db.rollback()  # Always rollback — no test data persists

@pytest.fixture
def test_merchant(clean_db):
    """Create a test merchant scoped to the test"""
    merchant = Merchant(
        id=uuid4(),
        name="Test Merchant",
        tenant_id=TEST_TENANT_ID,
        plan="pro",
        gateway_preferences=["stripe", "adyen"]
    )
    clean_db.add(merchant)
    return merchant
```

**Golden rule:** Tests must not depend on test execution order and must not leave side effects. Transaction rollback guarantees this without sacrificing real DB testing.

---

*Last updated: 2024-01-15*
