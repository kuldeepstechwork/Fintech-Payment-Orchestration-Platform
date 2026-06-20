"""
Load test for Payment Platform.
Simulates realistic payment traffic patterns.

Run: locust -f locustfile.py --headless -u 1000 -r 50 --run-time 10m
     locust -f locustfile.py --host https://api.payment-platform.com

Scenarios:
- 70% payment initiation
- 20% payment status check
- 5% refund
- 5% merchant dashboard query
"""
from locust import HttpUser, task, between, events
from faker import Faker
import random
import uuid

fake = Faker()

CURRENCIES = ["USD", "EUR", "GBP", "SGD"]
TEST_TOKENS = ["tok_visa", "tok_mastercard", "tok_amex"]

# Pre-generated auth token (replace with real JWT in CI)
TEST_JWT = "Bearer eyJ..."


class PaymentUser(HttpUser):
    """Simulates a merchant making payment API calls."""
    
    wait_time = between(0.1, 1.0)  # 1-10 requests/second per user
    
    def on_start(self):
        """Initialize user session."""
        self.payment_ids = []
        self.headers = {
            "Authorization": TEST_JWT,
            "Content-Type": "application/json",
        }

    @task(70)
    def create_payment(self):
        """Create a new payment — most common operation."""
        idempotency_key = str(uuid.uuid4())
        with self.client.post(
            "/v1/payments",
            headers={**self.headers, "Idempotency-Key": idempotency_key},
            json={
                "amount": random.randint(100, 100000),  # $1 - $1000
                "currency": random.choice(CURRENCIES),
                "card_token": random.choice(TEST_TOKENS),
                "description": fake.sentence(),
            },
            catch_response=True,
            name="/v1/payments [POST]",
        ) as response:
            if response.status_code == 201:
                data = response.json()
                self.payment_ids.append(data.get("id"))
                response.success()
            elif response.status_code in (402, 422):
                # Declined or validation error — expected in some cases
                response.success()
            else:
                response.failure(f"Unexpected status: {response.status_code}")

    @task(20)
    def get_payment_status(self):
        """Check payment status — read-heavy workload."""
        if not self.payment_ids:
            return
        payment_id = random.choice(self.payment_ids)
        with self.client.get(
            f"/v1/payments/{payment_id}",
            headers=self.headers,
            catch_response=True,
            name="/v1/payments/{id} [GET]",
        ) as response:
            if response.status_code in (200, 404):
                response.success()
            else:
                response.failure(f"Unexpected status: {response.status_code}")

    @task(5)
    def create_refund(self):
        """Initiate a refund."""
        if not self.payment_ids:
            return
        payment_id = random.choice(self.payment_ids)
        with self.client.post(
            f"/v1/payments/{payment_id}/refunds",
            headers={**self.headers, "Idempotency-Key": str(uuid.uuid4())},
            json={"reason": "customer_request"},
            catch_response=True,
            name="/v1/payments/{id}/refunds [POST]",
        ) as response:
            if response.status_code in (201, 422):
                response.success()
            else:
                response.failure(f"Unexpected: {response.status_code}")

    @task(5)
    def list_payments(self):
        """List merchant payments — dashboard query."""
        with self.client.get(
            "/v1/payments?per_page=20",
            headers=self.headers,
            catch_response=True,
            name="/v1/payments [LIST]",
        ) as response:
            if response.status_code == 200:
                response.success()
            else:
                response.failure(f"Unexpected: {response.status_code}")


@events.quitting.add_listener
def on_quitting(environment, **kwargs):
    """Custom assertions on test completion."""
    stats = environment.stats
    total = stats.total
    
    print(f"\n{'='*60}")
    print(f"LOAD TEST RESULTS")
    print(f"{'='*60}")
    print(f"Total requests: {total.num_requests}")
    print(f"Failures: {total.num_failures} ({total.fail_ratio:.2%})")
    print(f"P99 latency: {total.get_response_time_percentile(0.99):.0f}ms")
    print(f"RPS: {total.current_rps:.1f}")
    
    # SLA assertions
    assert total.fail_ratio < 0.001, f"Error rate {total.fail_ratio:.2%} exceeds 0.1% SLA"
    assert total.get_response_time_percentile(0.99) < 200, \
        f"P99 latency {total.get_response_time_percentile(0.99):.0f}ms exceeds 200ms SLA"
    print("✅ All SLA targets met!")
