"""add durable RemnaWave lifecycle state and capacity assignment

Revision ID: 0097
Revises: 0096
Create Date: 2026-07-21
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op


revision: str = '0097'
down_revision: Union[str, None] = '0096'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = inspector.get_table_names()

    if 'subscriptions' in tables:
        subscription_columns = {column['name'] for column in inspector.get_columns('subscriptions')}
        if 'assigned_capacity_squad_uuid' not in subscription_columns:
            op.add_column('subscriptions', sa.Column('assigned_capacity_squad_uuid', sa.String(255), nullable=True))

        indexes = {index['name'] for index in sa.inspect(bind).get_indexes('subscriptions')}
        if 'ix_subscriptions_assigned_capacity_squad_uuid' not in indexes:
            op.create_index(
                'ix_subscriptions_assigned_capacity_squad_uuid',
                'subscriptions',
                ['assigned_capacity_squad_uuid'],
            )

    if 'remnawave_lifecycle_states' not in tables:
        op.create_table(
            'remnawave_lifecycle_states',
            sa.Column('id', sa.Integer(), nullable=False),
            sa.Column('subscription_id', sa.Integer(), nullable=False),
            sa.Column('user_id', sa.Integer(), nullable=False),
            sa.Column('action', sa.String(16), nullable=False, server_default='update'),
            sa.Column('operation', sa.String(32), nullable=False, server_default='reconcile'),
            sa.Column('desired_revision', sa.BigInteger(), nullable=False, server_default='0'),
            sa.Column('delivered_revision', sa.BigInteger(), nullable=False, server_default='0'),
            sa.Column('attempts', sa.Integer(), nullable=False, server_default='0'),
            sa.Column('next_attempt_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('locked_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('locked_revision', sa.BigInteger(), nullable=True),
            sa.Column('last_error', sa.Text(), nullable=True),
            sa.Column('delivered_at', sa.DateTime(timezone=True), nullable=True),
            sa.Column('created_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.Column('updated_at', sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
            sa.CheckConstraint(
                'desired_revision >= delivered_revision',
                name='ck_remnawave_lifecycle_revision_order',
            ),
            sa.ForeignKeyConstraint(['subscription_id'], ['subscriptions.id'], ondelete='CASCADE'),
            sa.ForeignKeyConstraint(['user_id'], ['users.id'], ondelete='CASCADE'),
            sa.PrimaryKeyConstraint('id'),
        )
        op.create_index(
            'ix_remnawave_lifecycle_states_subscription_id',
            'remnawave_lifecycle_states',
            ['subscription_id'],
            unique=True,
        )
        op.create_index('ix_remnawave_lifecycle_states_user_id', 'remnawave_lifecycle_states', ['user_id'])
        op.create_index(
            'ix_remnawave_lifecycle_pending',
            'remnawave_lifecycle_states',
            ['next_attempt_at', 'locked_at'],
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = inspector.get_table_names()

    if 'remnawave_lifecycle_states' in tables:
        op.drop_table('remnawave_lifecycle_states')

    if 'subscriptions' in tables:
        indexes = {index['name'] for index in sa.inspect(bind).get_indexes('subscriptions')}
        if 'ix_subscriptions_assigned_capacity_squad_uuid' in indexes:
            op.drop_index('ix_subscriptions_assigned_capacity_squad_uuid', table_name='subscriptions')
        columns = {column['name'] for column in sa.inspect(bind).get_columns('subscriptions')}
        if 'assigned_capacity_squad_uuid' in columns:
            op.drop_column('subscriptions', 'assigned_capacity_squad_uuid')
