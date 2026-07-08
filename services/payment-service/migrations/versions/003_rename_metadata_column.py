"""
Migration: Rename payments.metadata to payments.payment_metadata.

REASON: `metadata` is a reserved attribute name on SQLAlchemy's
DeclarativeBase (holds the MetaData instance) — a mapped column literally
named `metadata` fails to map at all (InvalidRequestError). The ORM model
was fixed to use `payment_metadata`; this migration renames the underlying
column to match on any environment where the `payments` table was already
provisioned under the old name.

Revision ID: 003
Revises: 002
Create Date: 2026-07-08
"""
from alembic import op
import sqlalchemy as sa


revision = '003'
down_revision = '002'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column('payments', 'metadata',
                    new_column_name='payment_metadata',
                    existing_type=sa.JSON())


def downgrade() -> None:
    op.alter_column('payments', 'payment_metadata',
                    new_column_name='metadata',
                    existing_type=sa.JSON())
