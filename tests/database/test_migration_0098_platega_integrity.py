from __future__ import annotations

import importlib

import sqlalchemy as sa
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext


def _run(connection, function) -> None:
    context = MigrationContext.configure(connection)
    with Operations.context(context):
        function()


def test_migration_0098_upgrade_downgrade_and_reupgrade_preserves_payments(tmp_path):
    migration = importlib.import_module('migrations.alembic.versions.0098_platega_payment_integrity')
    engine = sa.create_engine(f'sqlite:///{tmp_path / "migration.sqlite"}')

    with engine.begin() as connection:
        connection.execute(sa.text('CREATE TABLE users (id INTEGER PRIMARY KEY)'))
        connection.execute(sa.text('CREATE TABLE subscriptions (id INTEGER PRIMARY KEY)'))
        connection.execute(sa.text('CREATE TABLE transactions (id INTEGER PRIMARY KEY)'))
        connection.execute(
            sa.text(
                'CREATE TABLE platega_payments ('
                'id INTEGER PRIMARY KEY, correlation_id TEXT NOT NULL, amount_kopeks INTEGER NOT NULL)'
            )
        )
        connection.execute(
            sa.text("INSERT INTO platega_payments (id, correlation_id, amount_kopeks) VALUES (7, 'c', 12345)")
        )
        _run(connection, migration.upgrade)
        _run(connection, migration.upgrade)

    inspector = sa.inspect(engine)
    assert {'platega_payment_events', 'platega_payment_transitions', 'platega_payment_effects'} <= set(
        inspector.get_table_names()
    )
    payment_columns = {column['name'] for column in inspector.get_columns('platega_payments')}
    assert {'create_state', 'reversal_debt_kopeks', 'provider_validated_at'} <= payment_columns

    with engine.begin() as connection:
        _run(connection, migration.downgrade)
    inspector = sa.inspect(engine)
    assert 'platega_payment_events' not in inspector.get_table_names()
    with engine.connect() as connection:
        assert connection.scalar(sa.text('SELECT amount_kopeks FROM platega_payments WHERE id = 7')) == 12345

    with engine.begin() as connection:
        _run(connection, migration.upgrade)
    assert 'platega_payment_events' in sa.inspect(engine).get_table_names()
