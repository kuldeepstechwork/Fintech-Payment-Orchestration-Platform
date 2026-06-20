"""
Unit tests for Payment domain aggregate.
Tests state machine transitions, business rules, and event generation.
"""
import pytest
from uuid import uuid4
from datetime import datetime
from unittest.mock import MagicMock
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../services/payment-service"))

from app.models.payment import Payment, PaymentAggregate, PaymentStatus, VALID_TRANSITIONS


@pytest.fixture
def payment():
    p = Payment()
    p.id = uuid4()
    p.merchant_id = uuid4()
    p.tenant_id = "test-tenant"
    p.idempotency_key = "test-key-123"
    p.status = "INITIATING"
    p.amount = 10000  # $100.00
    p.currency = "USD"
    p.payment_method = "CARD"
    p.refunded_amount = 0
    p.version = 1
    return p


class TestPaymentStateMachine:
    def test_valid_transition_initiating_to_pending(self, payment):
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("PENDING")
        assert aggregate.status == "PENDING"

    def test_valid_transition_pending_to_authorized(self, payment):
        payment.status = "PENDING"
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("AUTHORIZED")
        assert aggregate.status == "AUTHORIZED"

    def test_valid_transition_authorized_to_captured(self, payment):
        payment.status = "AUTHORIZED"
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("CAPTURED")
        assert aggregate.status == "CAPTURED"

    def test_invalid_transition_initiating_to_settled(self, payment):
        aggregate = PaymentAggregate(payment)
        with pytest.raises(ValueError, match="Invalid transition"):
            aggregate.transition_to("SETTLED")

    def test_invalid_transition_failed_is_terminal(self, payment):
        payment.status = "FAILED"
        aggregate = PaymentAggregate(payment)
        with pytest.raises(ValueError, match="Invalid transition"):
            aggregate.transition_to("PENDING")

    def test_invalid_transition_refunded_is_terminal(self, payment):
        payment.status = "REFUNDED"
        aggregate = PaymentAggregate(payment)
        with pytest.raises(ValueError):
            aggregate.transition_to("CAPTURED")

    def test_version_increments_on_transition(self, payment):
        aggregate = PaymentAggregate(payment)
        initial_version = payment.version
        aggregate.transition_to("PENDING")
        assert payment.version == initial_version + 1

    def test_domain_events_emitted_on_transition(self, payment):
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("PENDING")
        events = aggregate.collect_events()
        assert len(events) == 1
        assert events[0]["event_type"] == "PAYMENT_PENDING"

    def test_collecting_events_clears_them(self, payment):
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("PENDING")
        events1 = aggregate.collect_events()
        events2 = aggregate.collect_events()
        assert len(events1) == 1
        assert len(events2) == 0

    def test_multiple_transitions_emit_multiple_events(self, payment):
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("PENDING")
        aggregate.transition_to("AUTHORIZED")
        aggregate.transition_to("CAPTURED")
        events = aggregate.collect_events()
        assert len(events) == 3
        event_types = [e["event_type"] for e in events]
        assert "PAYMENT_PENDING" in event_types
        assert "PAYMENT_AUTHORIZED" in event_types
        assert "PAYMENT_CAPTURED" in event_types

    def test_authorized_at_set_on_authorization(self, payment):
        payment.status = "PENDING"
        aggregate = PaymentAggregate(payment)
        before = datetime.utcnow()
        aggregate.transition_to("AUTHORIZED")
        assert payment.authorized_at is not None
        assert payment.authorized_at >= before

    def test_captured_at_set_on_capture(self, payment):
        payment.status = "AUTHORIZED"
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("CAPTURED")
        assert payment.captured_at is not None

    def test_context_included_in_event_payload(self, payment):
        aggregate = PaymentAggregate(payment)
        context = {"gateway": "stripe", "error_code": "card_declined"}
        aggregate.transition_to("FAILED", context=context)
        events = aggregate.collect_events()
        assert events[0]["payload"]["context"]["gateway"] == "stripe"

    def test_all_valid_transitions_defined(self):
        """Ensure every status has a transition entry (even terminal states with empty sets)."""
        for status in PaymentStatus:
            assert status in VALID_TRANSITIONS, f"Missing transition for {status}"


class TestPaymentBusinessRules:
    def test_amount_in_payment_event(self, payment):
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("PENDING")
        events = aggregate.collect_events()
        assert events[0]["payload"]["amount"] == 10000

    def test_tenant_id_in_event(self, payment):
        aggregate = PaymentAggregate(payment)
        aggregate.transition_to("PENDING")
        events = aggregate.collect_events()
        assert events[0]["payload"]["tenant_id"] == "test-tenant"
