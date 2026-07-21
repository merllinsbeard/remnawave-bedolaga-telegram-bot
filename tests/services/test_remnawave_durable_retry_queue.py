from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest_asyncio
from sqlalchemy import text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.database.models import RemnaWaveLifecycleState
from app.services.remnawave_retry_queue import RemnaWaveRetryQueue


@pytest_asyncio.fixture
async def lifecycle_db(tmp_path: Path):
    engine = create_async_engine(
        f'sqlite+aiosqlite:///{tmp_path / "lifecycle.sqlite"}',
        connect_args={'timeout': 0.05},
    )
    async with engine.begin() as connection:
        await connection.execute(text('CREATE TABLE users (id INTEGER PRIMARY KEY)'))
        await connection.execute(text('CREATE TABLE subscriptions (id INTEGER PRIMARY KEY)'))
        await connection.execute(text('INSERT INTO users (id) VALUES (7)'))
        await connection.execute(text('INSERT INTO subscriptions (id) VALUES (11)'))
        await connection.run_sync(RemnaWaveLifecycleState.__table__.create)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        await engine.dispose()


async def test_durable_queue_concurrency_idempotency_and_revision_fencing(lifecycle_db):
    queue = RemnaWaveRetryQueue(session_factory=lifecycle_db, interval_seconds=1)

    # Concurrent writers coalesce into one row and never lose an increment.
    await asyncio.gather(*[queue.enqueue(11, 7, 'update', operation='reconcile') for _ in range(4)])
    async with lifecycle_db() as db:
        rows = list((await db.execute(text('SELECT * FROM remnawave_lifecycle_states'))).mappings())
    assert len(rows) == 1
    assert rows[0]['desired_revision'] == 4
    assert rows[0]['delivered_revision'] == 0

    await queue.mark_delivered(11, 4)

    # Every lifecycle path records a durable desired revision; duplicate intent
    # remains one coalesced row and is safe to apply repeatedly.
    for operation in ('create', 'retry', 'renew', 'switch', 'expire', 'suspend', 'resume', 'reconcile'):
        first_revision = await queue.enqueue(11, 7, 'update', operation=operation)
        second_revision = await queue.enqueue(11, 7, 'update', operation=operation)
        assert second_revision == first_revision + 1
        assert await queue.pending_count() == 1
        await queue.mark_delivered(11, second_revision)

    # A claimed revision is fenced from another worker until delivered or its
    # lock becomes stale.
    next_revision = await queue.enqueue(11, 7, 'update', operation='renew')
    first_worker = RemnaWaveRetryQueue(session_factory=lifecycle_db, interval_seconds=1)
    second_worker = RemnaWaveRetryQueue(session_factory=lifecycle_db, interval_seconds=1)
    first_claim = await first_worker._claim_pending()
    second_claim = await second_worker._claim_pending()
    assert [item.desired_revision for item in first_claim] == [next_revision]
    assert second_claim == []

    # Enqueue while the first worker owns the row. The new revision must not
    # steal that lock or run concurrently.
    later_revision = await queue.enqueue(11, 7, 'update', operation='switch')
    assert later_revision == next_revision + 1
    assert await queue.pending_count() == 1
    assert await second_worker._claim_pending() == []

    await first_worker.mark_delivered(
        11,
        next_revision,
        lock_token=first_claim[0].lock_token,
    )
    second_claim = await second_worker._claim_pending()
    assert [item.desired_revision for item in second_claim] == [later_revision]

    # A stale failure from the old revision cannot release the new worker lock.
    await first_worker.mark_failed(
        11,
        next_revision,
        'late failure',
        lock_token=first_claim[0].lock_token,
    )
    assert await first_worker._claim_pending() == []

    # Even a timeout reclaim of the same revision has a new claim token.
    async with lifecycle_db() as db:
        await db.execute(
            update(RemnaWaveLifecycleState)
            .where(RemnaWaveLifecycleState.subscription_id == 11)
            .values(locked_at=datetime.now(UTC) - timedelta(hours=1))
        )
        await db.commit()
    reclaimed = await first_worker._claim_pending()
    assert [item.desired_revision for item in reclaimed] == [later_revision]
    await second_worker.mark_failed(
        11,
        later_revision,
        'stale same-revision worker',
        lock_token=second_claim[0].lock_token,
    )
    assert await second_worker._claim_pending() == []
    await first_worker.mark_delivered(
        11,
        later_revision,
        lock_token=reclaimed[0].lock_token,
    )
    assert await queue.pending_count() == 0
