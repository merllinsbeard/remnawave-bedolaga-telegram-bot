"""Durable coalescing retry queue for RemnaWave lifecycle delivery."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

import structlog
from sqlalchemy import and_, case, false, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.database.database import AsyncSessionLocal
from app.database.models import RemnaWaveLifecycleState


logger = structlog.get_logger(__name__)

RetryAction = Literal['create', 'update']


@dataclass(frozen=True)
class ClaimedLifecycleDelivery:
    subscription_id: int
    user_id: int
    action: RetryAction
    operation: str
    desired_revision: int
    attempts: int
    lock_token: datetime


class RemnaWaveRetryQueue:
    def __init__(
        self,
        max_retries: int = 5,
        interval_seconds: int | None = None,
        *,
        session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
        processor: Callable[[ClaimedLifecycleDelivery], Awaitable[bool]] | None = None,
    ) -> None:
        # max_retries now caps the exponential-backoff exponent. Durable rows are
        # never dropped after an arbitrary attempt count.
        self._backoff_exponent_cap = max(1, max_retries)
        self._interval = interval_seconds or settings.REMNAWAVE_LIFECYCLE_RETRY_INTERVAL_SECONDS
        self._lock_timeout = settings.REMNAWAVE_LIFECYCLE_LOCK_TIMEOUT_SECONDS
        self._session_factory = session_factory
        self._processor = processor
        self._task: asyncio.Task | None = None

    async def pending_count(self) -> int:
        async with self._session_factory() as db:
            result = await db.execute(
                select(func.count(RemnaWaveLifecycleState.id)).where(
                    RemnaWaveLifecycleState.desired_revision > RemnaWaveLifecycleState.delivered_revision
                )
            )
            return int(result.scalar_one())

    async def enqueue(
        self,
        subscription_id: int,
        user_id: int,
        action: RetryAction = 'create',
        *,
        operation: str = 'retry',
        db: AsyncSession | None = None,
        commit: bool = True,
    ) -> int:
        """Persist latest desired state and return its monotonic revision."""

        if db is None:
            for attempt in range(12):
                try:
                    async with self._session_factory() as owned_db:
                        return await self.enqueue(
                            subscription_id,
                            user_id,
                            action,
                            operation=operation,
                            db=owned_db,
                            commit=True,
                        )
                except OperationalError as error:
                    if 'database is locked' not in str(error).lower() or attempt == 11:
                        raise
                    await asyncio.sleep(min(0.005 * (2**attempt), 0.1))
            raise RuntimeError('unreachable lifecycle enqueue retry state')

        values = {
            'subscription_id': subscription_id,
            'user_id': user_id,
            'action': action,
            'operation': operation,
            'desired_revision': 1,
            'delivered_revision': 0,
            'attempts': 0,
            'next_attempt_at': datetime.now(UTC),
            'locked_at': None,
            'locked_revision': None,
            'last_error': None,
        }
        update_values = {
            'user_id': user_id,
            'action': action,
            'operation': operation,
            'desired_revision': RemnaWaveLifecycleState.desired_revision + 1,
            'next_attempt_at': datetime.now(UTC),
            'last_error': None,
            'updated_at': datetime.now(UTC),
        }

        dialect = db.bind.dialect.name if db.bind is not None else ''
        if dialect == 'postgresql':
            statement = postgresql_insert(RemnaWaveLifecycleState).values(**values)
            statement = statement.on_conflict_do_update(
                index_elements=[RemnaWaveLifecycleState.subscription_id],
                set_=update_values,
            ).returning(RemnaWaveLifecycleState.desired_revision)
        elif dialect == 'sqlite':
            statement = sqlite_insert(RemnaWaveLifecycleState).values(**values)
            statement = statement.on_conflict_do_update(
                index_elements=[RemnaWaveLifecycleState.subscription_id],
                set_=update_values,
            ).returning(RemnaWaveLifecycleState.desired_revision)
        else:
            state = await db.scalar(
                select(RemnaWaveLifecycleState)
                .where(RemnaWaveLifecycleState.subscription_id == subscription_id)
                .with_for_update()
            )
            if state is None:
                state = RemnaWaveLifecycleState(**values)
                db.add(state)
            else:
                state.user_id = user_id
                state.action = action
                state.operation = operation
                state.desired_revision += 1
                state.next_attempt_at = datetime.now(UTC)
                state.last_error = None
            await db.flush()
            revision = int(state.desired_revision)
            if commit:
                await db.commit()
            return revision

        result = await db.execute(statement)
        revision = int(result.scalar_one())
        if commit:
            await db.commit()
        logger.info(
            'Persisted RemnaWave lifecycle delivery',
            subscription_id=subscription_id,
            action=action,
            operation=operation,
            desired_revision=revision,
        )
        return revision

    async def mark_delivered(
        self,
        subscription_id: int,
        revision: int,
        *,
        lock_token: datetime | None = None,
        db: AsyncSession | None = None,
        commit: bool = True,
    ) -> None:
        if db is None:
            async with self._session_factory() as owned_db:
                await self.mark_delivered(
                    subscription_id,
                    revision,
                    lock_token=lock_token,
                    db=owned_db,
                    commit=True,
                )
                return

        now = datetime.now(UTC)
        owns_lock = (
            and_(
                RemnaWaveLifecycleState.locked_revision == revision,
                RemnaWaveLifecycleState.locked_at == lock_token,
            )
            if lock_token is not None
            else false()
        )
        inline_unlocked = RemnaWaveLifecycleState.locked_revision.is_(None) if lock_token is None else false()
        can_finalize = owns_lock | inline_unlocked
        await db.execute(
            update(RemnaWaveLifecycleState)
            .where(RemnaWaveLifecycleState.subscription_id == subscription_id)
            .values(
                delivered_revision=case(
                    (RemnaWaveLifecycleState.delivered_revision < revision, revision),
                    else_=RemnaWaveLifecycleState.delivered_revision,
                ),
                attempts=case((can_finalize, 0), else_=RemnaWaveLifecycleState.attempts),
                locked_at=case((can_finalize, None), else_=RemnaWaveLifecycleState.locked_at),
                locked_revision=case((can_finalize, None), else_=RemnaWaveLifecycleState.locked_revision),
                last_error=case((can_finalize, None), else_=RemnaWaveLifecycleState.last_error),
                next_attempt_at=case(
                    (
                        can_finalize & (RemnaWaveLifecycleState.desired_revision <= revision),
                        None,
                    ),
                    else_=RemnaWaveLifecycleState.next_attempt_at,
                ),
                delivered_at=now,
                updated_at=now,
            )
        )
        if commit:
            await db.commit()

    async def mark_failed(
        self,
        subscription_id: int,
        revision: int,
        error: str,
        *,
        lock_token: datetime | None = None,
    ) -> None:
        async with self._session_factory() as db:
            state = await db.scalar(
                select(RemnaWaveLifecycleState)
                .where(RemnaWaveLifecycleState.subscription_id == subscription_id)
                .with_for_update()
            )
            if state is None:
                return
            owns_lock = state.locked_revision == revision and lock_token is not None and state.locked_at == lock_token
            is_current_inline_attempt = (
                lock_token is None and state.locked_revision is None and state.desired_revision == revision
            )
            if not owns_lock and not is_current_inline_attempt:
                logger.info(
                    'Ignoring stale RemnaWave lifecycle failure',
                    subscription_id=subscription_id,
                    attempted_revision=revision,
                    locked_revision=state.locked_revision,
                )
                return
            exponent = min(max(int(state.attempts), 1), self._backoff_exponent_cap)
            state.locked_at = None
            state.locked_revision = None
            state.last_error = error[:1000]
            state.next_attempt_at = datetime.now(UTC) + timedelta(seconds=self._interval * (2 ** (exponent - 1)))
            state.updated_at = datetime.now(UTC)
            await db.commit()
            logger.warning(
                'RemnaWave lifecycle delivery remains pending',
                subscription_id=subscription_id,
                attempted_revision=revision,
                desired_revision=state.desired_revision,
                attempts=state.attempts,
            )

    async def _claim_pending(self, *, limit: int = 50) -> list[ClaimedLifecycleDelivery]:
        now = datetime.now(UTC)
        stale_before = now - timedelta(seconds=self._lock_timeout)
        async with self._session_factory() as db:
            candidate_result = await db.execute(
                select(RemnaWaveLifecycleState.id)
                .where(
                    RemnaWaveLifecycleState.desired_revision > RemnaWaveLifecycleState.delivered_revision,
                    or_(
                        RemnaWaveLifecycleState.next_attempt_at.is_(None),
                        RemnaWaveLifecycleState.next_attempt_at <= now,
                    ),
                    or_(
                        RemnaWaveLifecycleState.locked_at.is_(None),
                        RemnaWaveLifecycleState.locked_at < stale_before,
                    ),
                )
                .order_by(RemnaWaveLifecycleState.next_attempt_at, RemnaWaveLifecycleState.id)
                .limit(limit)
            )
            claimed: list[ClaimedLifecycleDelivery] = []
            for state_id in candidate_result.scalars().all():
                # Atomic compare-and-set makes claiming safe even on SQLite,
                # where SELECT FOR UPDATE/SKIP LOCKED has no effect.
                claim_result = await db.execute(
                    update(RemnaWaveLifecycleState)
                    .where(
                        RemnaWaveLifecycleState.id == state_id,
                        RemnaWaveLifecycleState.desired_revision > RemnaWaveLifecycleState.delivered_revision,
                        or_(
                            RemnaWaveLifecycleState.next_attempt_at.is_(None),
                            RemnaWaveLifecycleState.next_attempt_at <= now,
                        ),
                        or_(
                            RemnaWaveLifecycleState.locked_at.is_(None),
                            RemnaWaveLifecycleState.locked_at < stale_before,
                        ),
                    )
                    .values(
                        locked_at=now,
                        locked_revision=RemnaWaveLifecycleState.desired_revision,
                        attempts=RemnaWaveLifecycleState.attempts + 1,
                        updated_at=now,
                    )
                    .returning(
                        RemnaWaveLifecycleState.subscription_id,
                        RemnaWaveLifecycleState.user_id,
                        RemnaWaveLifecycleState.action,
                        RemnaWaveLifecycleState.operation,
                        RemnaWaveLifecycleState.desired_revision,
                        RemnaWaveLifecycleState.attempts,
                        RemnaWaveLifecycleState.locked_at,
                    )
                )
                row = claim_result.one_or_none()
                if row is None:
                    continue
                claimed.append(
                    ClaimedLifecycleDelivery(
                        subscription_id=row.subscription_id,
                        user_id=row.user_id,
                        action=row.action,
                        operation=row.operation,
                        desired_revision=row.desired_revision,
                        attempts=row.attempts,
                        lock_token=row.locked_at,
                    )
                )
            await db.commit()
            return claimed

    async def _process_claimed(self, item: ClaimedLifecycleDelivery) -> bool:
        if self._processor is not None:
            return await self._processor(item)

        from app.database.crud.subscription import get_subscription_by_id
        from app.services.subscription_service import SubscriptionService

        async with self._session_factory() as db:
            subscription = await get_subscription_by_id(db, item.subscription_id)
            if subscription is None:
                logger.warning('Retry subscription no longer exists', subscription_id=item.subscription_id)
                return True

            service = SubscriptionService()
            if not service.is_configured:
                return False

            result = await service.deliver_remnawave_lifecycle(
                db,
                subscription,
                operation='retry',
                lifecycle_revision=item.desired_revision,
            )
            return result is not None

    async def process_pending(self) -> None:
        for item in await self._claim_pending():
            try:
                success = await self._process_claimed(item)
                if success:
                    await self.mark_delivered(
                        item.subscription_id,
                        item.desired_revision,
                        lock_token=item.lock_token,
                    )
                else:
                    await self.mark_failed(
                        item.subscription_id,
                        item.desired_revision,
                        'delivery returned no result',
                        lock_token=item.lock_token,
                    )
            except Exception as error:
                await self.mark_failed(
                    item.subscription_id,
                    item.desired_revision,
                    str(error),
                    lock_token=item.lock_token,
                )

    async def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run_loop(self) -> None:
        try:
            # Recover persisted work immediately after process restart.
            await self.process_pending()
            while True:
                await asyncio.sleep(self._interval)
                await self.process_pending()
        except asyncio.CancelledError:
            raise


remnawave_retry_queue = RemnaWaveRetryQueue()
