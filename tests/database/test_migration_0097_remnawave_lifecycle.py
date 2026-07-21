from __future__ import annotations

import importlib

import sqlalchemy as sa
from alembic.operations import Operations
from alembic.runtime.migration import MigrationContext


def _run(connection, function) -> None:
    context = MigrationContext.configure(connection)
    with Operations.context(context):
        function()


def test_migration_0097_upgrade_downgrade_and_reupgrade_preserves_subscriptions(tmp_path):
    migration = importlib.import_module('migrations.alembic.versions.0097_remnawave_durable_lifecycle')
    engine = sa.create_engine(f'sqlite:///{tmp_path / "migration.sqlite"}')

    with engine.begin() as connection:
        connection.execute(sa.text('CREATE TABLE users (id INTEGER PRIMARY KEY)'))
        connection.execute(sa.text('CREATE TABLE subscriptions (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL)'))
        connection.execute(sa.text('INSERT INTO users (id) VALUES (1)'))
        connection.execute(sa.text('INSERT INTO subscriptions (id, user_id) VALUES (10, 1)'))
        _run(connection, migration.upgrade)

    inspector = sa.inspect(engine)
    assert 'remnawave_lifecycle_states' in inspector.get_table_names()
    assert 'locked_revision' in {column['name'] for column in inspector.get_columns('remnawave_lifecycle_states')}
    assert 'assigned_capacity_squad_uuid' in {column['name'] for column in inspector.get_columns('subscriptions')}

    # Re-running guarded upgrade is a safe no-op.
    with engine.begin() as connection:
        _run(connection, migration.upgrade)
        connection.execute(
            sa.text(
                'INSERT INTO remnawave_lifecycle_states '
                '(subscription_id, user_id, action, operation, desired_revision, delivered_revision, attempts) '
                "VALUES (10, 1, 'update', 'reconcile', 1, 0, 0)"
            )
        )

    with engine.begin() as connection:
        _run(connection, migration.downgrade)

    inspector = sa.inspect(engine)
    assert 'remnawave_lifecycle_states' not in inspector.get_table_names()
    assert 'assigned_capacity_squad_uuid' not in {column['name'] for column in inspector.get_columns('subscriptions')}
    with engine.connect() as connection:
        assert connection.scalar(sa.text('SELECT COUNT(*) FROM subscriptions WHERE id = 10')) == 1

    # Roll-forward after rollback remains valid.
    with engine.begin() as connection:
        _run(connection, migration.upgrade)
    assert 'remnawave_lifecycle_states' in sa.inspect(engine).get_table_names()
