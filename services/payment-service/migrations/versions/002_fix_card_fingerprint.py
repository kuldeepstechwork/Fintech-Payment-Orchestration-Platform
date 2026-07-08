"""
Migration: Fix card fingerprint to use HMAC-SHA256 (PCI DSS compliance).

REASON: SHA-256(PAN) without a key is reversible via rainbow tables.
PCI DSS v4.0 Section 3.5.1 requires keyed hash for PAN fingerprinting.

IMPORTANT: After this migration runs, the rotation job must be executed to
re-fingerprint all existing payment records using HMAC-SHA256.
Run: python -m app.tasks.fingerprint_rotation_job

Revision ID: 002
Revises: 001
Create Date: 2024-06-20
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision = "002"
down_revision = "001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Rename old fingerprint column (preserve for rollback)
    op.alter_column(
        "payments",
        "card_fingerprint",
        new_column_name="card_fingerprint_legacy",
        existing_type=sa.String(64),
    )

    # Add new HMAC-based fingerprint columns
    op.add_column(
        "payments", sa.Column("card_fingerprint", sa.String(64), nullable=True)
    )
    op.add_column(
        "payments",
        sa.Column(
            "card_fingerprint_algorithm",
            sa.String(20),
            server_default="hmac-sha256",
            nullable=False,
        ),
    )
    op.add_column(
        "payments",
        sa.Column(
            "card_fingerprint_key_version",
            sa.Integer,
            server_default="1",
            nullable=False,
        ),
    )

    # Index for velocity checks (partial — only indexed records with fingerprint)
    op.create_index(
        "ix_payments_card_fingerprint",
        "payments",
        ["card_fingerprint"],
        postgresql_where=sa.text("card_fingerprint IS NOT NULL"),
    )

    # Add algorithm + key_version to outbox_events for audit trail
    op.add_column(
        "outbox_events", sa.Column("kafka_headers", postgresql.JSONB(), nullable=True)
    )


def downgrade() -> None:
    op.drop_index("ix_payments_card_fingerprint", table_name="payments")
    op.drop_column("payments", "card_fingerprint")
    op.drop_column("payments", "card_fingerprint_algorithm")
    op.drop_column("payments", "card_fingerprint_key_version")
    op.alter_column(
        "payments",
        "card_fingerprint_legacy",
        new_column_name="card_fingerprint",
        existing_type=sa.String(64),
    )
    op.drop_column("outbox_events", "kafka_headers")
