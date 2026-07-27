"""add durable Platega payment integrity ledger

Revision ID: 0098
Revises: 0097
Create Date: 2026-07-21
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = '0098'
down_revision: Union[str, None] = '0097'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _column_names(bind, table: str) -> set[str]:
    return {column['name'] for column in sa.inspect(bind).get_columns(table)}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    if 'platega_payments' in tables:
        columns = _column_names(bind, 'platega_payments')
        additions = (
            ('api_version', sa.Column('api_version', sa.String(8), nullable=False, server_default='v1')),
            ('provider_payment_method', sa.Column('provider_payment_method', sa.String(64), nullable=True)),
            ('merchant_id_hash', sa.Column('merchant_id_hash', sa.String(64), nullable=True)),
            ('payload_hash', sa.Column('payload_hash', sa.String(64), nullable=True)),
            ('create_request_hash', sa.Column('create_request_hash', sa.String(64), nullable=True)),
            ('create_state', sa.Column('create_state', sa.String(32), nullable=False, server_default='CREATED')),
            ('create_attempted_at', sa.Column('create_attempted_at', sa.DateTime(timezone=True), nullable=True)),
            ('create_completed_at', sa.Column('create_completed_at', sa.DateTime(timezone=True), nullable=True)),
            ('provider_validated_at', sa.Column('provider_validated_at', sa.DateTime(timezone=True), nullable=True)),
            ('terminal_at', sa.Column('terminal_at', sa.DateTime(timezone=True), nullable=True)),
            ('manual_reconcile_reason', sa.Column('manual_reconcile_reason', sa.Text(), nullable=True)),
            ('reversal_debt_kopeks', sa.Column('reversal_debt_kopeks', sa.Integer(), nullable=False, server_default='0')),
            ('integrity_revision', sa.Column('integrity_revision', sa.Integer(), nullable=False, server_default='0')),
        )
        for name, column in additions:
            if name not in columns:
                op.add_column('platega_payments', column)

    if 'platega_payment_events' not in tables:
        op.create_table(
            'platega_payment_events',
            sa.Column('id', sa.Integer(), nullable=False),
            sa.Column('payment_id', sa.Integer(), nullable=False),
            sa.Column('provider_transaction_id', sa.String(255), nullable=False),
            sa.Column('source', sa.String(16), nullable=False),
            sa.Column('status', sa.String(32), nullable=False),
            sa.Column('event_identity', sa.String(64), nullable=False),
            sa.Column('transition_identity', sa.String(64), nullable=False),
            sa.Column('raw_body_sha256', sa.String(64), nullable=False),
            sa.Column('redacted_metadata', sa.JSON(), nullable=False),
            sa.Column('received_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.ForeignKeyConstraint(['payment_id'], ['platega_payments.id'], ondelete='CASCADE'),
            sa.PrimaryKeyConstraint('id'),
            sa.UniqueConstraint('event_identity', name='uq_platega_payment_event_identity'),
        )
        op.create_index(
            'ix_platega_payment_events_payment_received',
            'platega_payment_events',
            ['payment_id', 'received_at'],
        )
        op.create_index(
            'ix_platega_payment_events_transition_identity',
            'platega_payment_events',
            ['transition_identity'],
        )

    if 'platega_payment_transitions' not in tables:
        op.create_table(
            'platega_payment_transitions',
            sa.Column('id', sa.Integer(), nullable=False),
            sa.Column('payment_id', sa.Integer(), nullable=False),
            sa.Column('first_event_id', sa.Integer(), nullable=False),
            sa.Column('provider_transaction_id', sa.String(255), nullable=False),
            sa.Column('status', sa.String(32), nullable=False),
            sa.Column('transition_identity', sa.String(64), nullable=False),
            sa.Column('processing_state', sa.String(24), nullable=False, server_default='PENDING'),
            sa.Column('attempts', sa.Integer(), nullable=False, server_default='0'),
            sa.Column('next_attempt_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('locked_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('lock_token', sa.String(64), nullable=True),
            sa.Column('last_error', sa.Text(), nullable=True),
            sa.Column('processed_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.ForeignKeyConstraint(['first_event_id'], ['platega_payment_events.id'], ondelete='RESTRICT'),
            sa.ForeignKeyConstraint(['payment_id'], ['platega_payments.id'], ondelete='CASCADE'),
            sa.PrimaryKeyConstraint('id'),
            sa.UniqueConstraint('transition_identity', name='uq_platega_payment_transition_identity'),
            sa.UniqueConstraint(
                'provider_transaction_id',
                'status',
                name='uq_platega_payment_transaction_status',
            ),
        )
        op.create_index(
            'ix_platega_payment_transitions_pending',
            'platega_payment_transitions',
            ['next_attempt_at', 'locked_at'],
        )

    if 'platega_payment_effects' not in tables:
        op.create_table(
            'platega_payment_effects',
            sa.Column('id', sa.Integer(), nullable=False),
            sa.Column('payment_id', sa.Integer(), nullable=False),
            sa.Column('effect_key', sa.String(128), nullable=False),
            sa.Column('effect_type', sa.String(32), nullable=False),
            sa.Column('state', sa.String(24), nullable=False, server_default='PLANNED'),
            sa.Column('target_user_id', sa.Integer(), nullable=True),
            sa.Column('target_subscription_id', sa.Integer(), nullable=True),
            sa.Column('target_transaction_id', sa.Integer(), nullable=True),
            sa.Column('amount_kopeks', sa.Integer(), nullable=False, server_default='0'),
            sa.Column('reversal_debt_kopeks', sa.Integer(), nullable=False, server_default='0'),
            sa.Column('before_json', sa.JSON(), nullable=True),
            sa.Column('after_json', sa.JSON(), nullable=True),
            sa.Column('last_error', sa.Text(), nullable=True),
            sa.Column('applied_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('reversed_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.ForeignKeyConstraint(['payment_id'], ['platega_payments.id'], ondelete='CASCADE'),
            sa.ForeignKeyConstraint(['target_subscription_id'], ['subscriptions.id'], ondelete='SET NULL'),
            sa.ForeignKeyConstraint(['target_transaction_id'], ['transactions.id'], ondelete='SET NULL'),
            sa.ForeignKeyConstraint(['target_user_id'], ['users.id'], ondelete='SET NULL'),
            sa.PrimaryKeyConstraint('id'),
            sa.UniqueConstraint('payment_id', 'effect_key', name='uq_platega_payment_effect_key'),
        )
        op.create_index('ix_platega_payment_effects_state', 'platega_payment_effects', ['state', 'payment_id'])


def downgrade() -> None:
    bind = op.get_bind()
    tables = set(sa.inspect(bind).get_table_names())

    for table in ('platega_payment_effects', 'platega_payment_transitions', 'platega_payment_events'):
        if table in tables:
            op.drop_table(table)

    if 'platega_payments' not in tables:
        return

    columns = _column_names(bind, 'platega_payments')
    for name in (
        'integrity_revision',
        'reversal_debt_kopeks',
        'manual_reconcile_reason',
        'terminal_at',
        'provider_validated_at',
        'create_completed_at',
        'create_attempted_at',
        'create_state',
        'create_request_hash',
        'payload_hash',
        'merchant_id_hash',
        'provider_payment_method',
        'api_version',
    ):
        if name in columns:
            op.drop_column('platega_payments', name)
