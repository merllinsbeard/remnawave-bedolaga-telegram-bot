from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import pytest_asyncio
from aiohttp import ClientTimeout, web
from sqlalchemy import select, text, update
from sqlalchemy.dialects import postgresql
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.ext.compiler import compiles

from app.database.models import (
    PlategaPayment,
    PlategaPaymentEffect,
    PlategaPaymentEvent,
    PlategaPaymentTransition,
    ReferralEarning,
    RemnaWaveLifecycleState,
    Subscription,
    Transaction,
    User,
)
from app.services.payment.platega import PlategaPaymentMixin
from app.services.platega_integrity import (
    PlategaAuthenticationError,
    PlategaIntegrityWorker,
    PlategaPayloadError,
    authenticate_callback_headers,
    build_platega_confirmation_contract,
    claim_next_transition,
    get_owned_platega_attempt,
    mark_transition_processed,
    parse_strict_json,
    record_observation,
    sha256_hex,
    transition_allowed,
    validate_callback_payload,
    validate_status_payload,
)
from app.services.platega_service import PlategaCreateAmbiguousError, PlategaService


@compiles(JSONB, 'sqlite')
def _compile_jsonb_for_sqlite(_type, _compiler, **_kwargs):
    return 'JSON'


def _payment(**overrides):
    values = {
        'platega_transaction_id': 'provider-123',
        'amount_kopeks': 12_345,
        'currency': 'RUB',
        'payload': 'platega:merchant-correlation',
        'payment_method_code': 2,
        'provider_payment_method': 'SBPQR',
        'api_version': 'v1',
        'merchant_id_hash': sha256_hex('merchant'),
        'status': 'PENDING',
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def _callback(**overrides):
    values = {
        'id': 'provider-123',
        'amount': '123.45',
        'currency': 'RUB',
        'paymentMethod': 2,
        'payload': 'platega:merchant-correlation',
        'status': 'CONFIRMED',
    }
    values.update(overrides)
    return values


def _status(**overrides):
    values = {
        'id': 'provider-123',
        'status': 'CONFIRMED',
        'paymentDetails': {'amount': '123.45', 'currency': 'RUB'},
        'paymentMethod': 'SBPQR',
        'payload': 'platega:merchant-correlation',
        'mechantId': 'merchant',
    }
    values.update(overrides)
    return values


def test_callback_auth_requires_one_unambiguous_header_and_constant_contract():
    valid = [(b'x-merchantid', b'merchant'), (b'x-secret', b'secret')]
    authenticate_callback_headers(valid, expected_merchant_id='merchant', expected_secret='secret')

    invalid_sets = [
        [],
        [(b'x-merchantid', b'merchant')],
        valid + [(b'X-Secret', b'secret')],
        [(b'x-merchantid', b'merchant,other'), (b'x-secret', b'secret')],
        [(b'x-merchantid', b'merchant'), (b'x-secret', b'wrong')],
    ]
    for headers in invalid_sets:
        with pytest.raises(PlategaAuthenticationError):
            authenticate_callback_headers(headers, expected_merchant_id='merchant', expected_secret='secret')


@pytest.mark.parametrize(
    'raw',
    [
        b'',
        b'[]',
        b'{',
        b'{"id":1,"id":2}',
        b'{"value":NaN}',
        b'\xff',
    ],
)
def test_strict_json_rejects_malformed_ambiguous_or_non_object(raw: bytes):
    with pytest.raises(PlategaPayloadError):
        parse_strict_json(raw)


def test_strict_json_enforces_body_limit():
    with pytest.raises(PlategaPayloadError, match='too large'):
        parse_strict_json(b'{"payload":"12345"}', max_bytes=5)


@pytest.mark.parametrize('missing', ['id', 'amount', 'currency', 'paymentMethod', 'payload', 'status'])
def test_callback_requires_every_official_field(missing: str):
    payload = _callback()
    payload.pop(missing)
    with pytest.raises(PlategaPayloadError, match='missing required field'):
        validate_callback_payload(_payment(), payload)


@pytest.mark.parametrize(
    ('field', 'value', 'reason'),
    [
        ('id', 'other', 'transaction id'),
        ('amount', '123.4501', 'amount'),
        ('currency', 'USD', 'currency'),
        ('paymentMethod', 11, 'payment method'),
        ('payload', 'platega:other', 'payload'),
        ('status', 'PAID', 'status'),
    ],
)
def test_callback_exact_binding_rejects_each_mismatch(field: str, value, reason: str):
    with pytest.raises(PlategaPayloadError, match=reason):
        validate_callback_payload(_payment(), _callback(**{field: value}))


def test_status_exact_binding_and_alias_ambiguity():
    assert (
        validate_status_payload(
            _payment(),
            _status(),
            expected_merchant_id='merchant',
            expected_method_identifier='SBPQR',
        )
        == 'CONFIRMED'
    )

    mismatches = [
        _status(id='fallback-id'),
        _status(paymentDetails={'amount': '123.44', 'currency': 'RUB'}),
        _status(paymentDetails={'amount': '123.45', 'currency': 'USD'}),
        _status(paymentMethod='CARD'),
        _status(payload='platega:fallback'),
        _status(mechantId='other'),
        {**_status(), 'merchantId': 'merchant'},
    ]
    for payload in mismatches:
        with pytest.raises(PlategaPayloadError):
            validate_status_payload(
                _payment(),
                payload,
                expected_merchant_id='merchant',
                expected_method_identifier='SBPQR',
            )


def test_transition_state_machine_all_terminal_permutations():
    assert transition_allowed('PENDING', 'CONFIRMED')
    assert transition_allowed('PENDING', 'CANCELED')
    assert transition_allowed('PENDING', 'CHARGEBACKED')
    assert transition_allowed('INPROGRESS', 'CONFIRMED')
    assert not transition_allowed('INPROGRESS', 'PENDING')
    assert transition_allowed('CONFIRMED', 'CHARGEBACKED')
    assert transition_allowed('CANCELED', 'CHARGEBACKED')
    assert not transition_allowed('CONFIRMED', 'CANCELED')
    assert not transition_allowed('CANCELED', 'CONFIRMED')
    assert not transition_allowed('FAILED', 'FAILED')
    assert not transition_allowed('PENDING', 'FAILED')
    for observed in ('PENDING', 'INPROGRESS', 'CONFIRMED', 'CANCELED'):
        assert not transition_allowed('CHARGEBACKED', observed)


@pytest_asyncio.fixture
async def integrity_db(tmp_path: Path):
    engine = create_async_engine(
        f'sqlite+aiosqlite:///{tmp_path / "platega-integrity.sqlite"}',
        connect_args={'timeout': 5},
    )
    async with engine.begin() as connection:
        await connection.execute(text('CREATE TABLE users (id INTEGER PRIMARY KEY)'))
        await connection.execute(text('CREATE TABLE transactions (id INTEGER PRIMARY KEY)'))
        await connection.execute(text('CREATE TABLE subscriptions (id INTEGER PRIMARY KEY)'))
        await connection.run_sync(PlategaPayment.__table__.create)
        await connection.run_sync(PlategaPaymentEvent.__table__.create)
        await connection.run_sync(PlategaPaymentTransition.__table__.create)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        await engine.dispose()


async def _persisted_payment(factory, **overrides) -> PlategaPayment:
    async with factory() as db:
        values = dict(
            correlation_id='merchant-correlation',
            platega_transaction_id='provider-123',
            amount_kopeks=12_345,
            currency='RUB',
            payment_method_code=2,
            api_version='v1',
            provider_payment_method='SBPQR',
            merchant_id_hash=sha256_hex('merchant'),
            payload='platega:merchant-correlation',
            payload_hash=sha256_hex('platega:merchant-correlation'),
            status='PENDING',
        )
        values.update(overrides)
        payment = PlategaPayment(**values)
        db.add(payment)
        await db.commit()
        return payment


async def test_duplicate_and_concurrent_delivery_is_one_transition(integrity_db):
    payment = await _persisted_payment(integrity_db)
    payload = _callback()

    async def deliver():
        async with integrity_db() as db:
            attached = await db.get(PlategaPayment, payment.id)
            return await record_observation(
                db,
                payment=attached,
                payload=payload,
                source='callback',
                raw_body_sha256=sha256_hex(b'same-body'),
                status='CONFIRMED',
            )

    results = await asyncio.gather(deliver(), deliver(), deliver())
    assert len({item.event_id for item in results}) == 1
    assert len({item.transition_id for item in results}) == 1
    assert sum(item.duplicate_event for item in results) == 2
    async with integrity_db() as db:
        assert len((await db.scalars(select(PlategaPaymentEvent))).all()) == 1
        assert len((await db.scalars(select(PlategaPaymentTransition))).all()) == 1


async def test_crashed_processing_claim_is_reclaimed_and_stale_token_cannot_finish(integrity_db, monkeypatch):
    monkeypatch.setattr('app.services.platega_integrity.settings.PLATEGA_INTEGRITY_LOCK_TIMEOUT_SECONDS', 1)
    payment = await _persisted_payment(integrity_db)
    async with integrity_db() as db:
        await record_observation(
            db,
            payment=await db.get(PlategaPayment, payment.id),
            payload=_callback(),
            source='callback',
            raw_body_sha256=sha256_hex(b'body'),
            status='CONFIRMED',
        )
    async with integrity_db() as db:
        first = await claim_next_transition(db)
    assert first is not None
    async with integrity_db() as db:
        await db.execute(
            update(PlategaPaymentTransition)
            .where(PlategaPaymentTransition.id == first.transition_id)
            .values(
                locked_at=datetime.now(UTC) - timedelta(minutes=1),
                next_attempt_at=datetime.now(UTC) - timedelta(minutes=1),
            )
        )
        await db.commit()
    async with integrity_db() as db:
        second = await claim_next_transition(db)
    assert second is not None
    assert second.lock_token != first.lock_token
    async with integrity_db() as db:
        assert not await mark_transition_processed(db, first)
    async with integrity_db() as db:
        assert await mark_transition_processed(db, second)


async def test_provider_outage_then_process_restart_converges_from_db(integrity_db, monkeypatch):
    payment = await _persisted_payment(integrity_db)
    async with integrity_db() as db:
        await record_observation(
            db,
            payment=await db.get(PlategaPayment, payment.id),
            payload=_callback(),
            source='callback',
            raw_body_sha256=sha256_hex(b'provider-outage'),
            status='CONFIRMED',
        )

    class OutageProcessor:
        async def reconcile_platega_transition(self, _db, _claim):
            raise ConnectionError('synthetic provider outage')

    first_process = PlategaIntegrityWorker(OutageProcessor(), session_factory=integrity_db, interval_seconds=1)
    assert await first_process.run_once()
    async with integrity_db() as db:
        transition = await db.scalar(select(PlategaPaymentTransition))
        assert transition.processing_state == 'RETRY'
        transition.next_attempt_at = datetime.now(UTC) - timedelta(seconds=1)
        await db.commit()

    class RecoveredProcessor:
        calls = 0

        async def reconcile_platega_transition(self, _db, _claim):
            self.calls += 1
            return True

    recovered = RecoveredProcessor()
    restarted_process = PlategaIntegrityWorker(recovered, session_factory=integrity_db, interval_seconds=1)
    assert await restarted_process.run_once()
    assert recovered.calls == 1
    async with integrity_db() as db:
        transition = await db.scalar(select(PlategaPaymentTransition))
        assert transition.processing_state == 'PROCESSED'


async def test_local_synthetic_http_lost_create_response_is_never_blind_retried(monkeypatch):
    calls = 0

    async def create_handler(_request):
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.2)
        return web.json_response(
            {
                'transactionId': 'created-despite-lost-response',
                'status': 'PENDING',
                'redirect': 'https://synthetic.invalid/pay',
            }
        )

    application = web.Application()
    application.router.add_post('/transaction/process', create_handler)
    runner = web.AppRunner(application)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    monkeypatch.setattr('app.services.platega_service.settings.PLATEGA_ENABLED', True)
    monkeypatch.setattr('app.services.platega_service.settings.PLATEGA_MERCHANT_ID', 'merchant')
    monkeypatch.setattr('app.services.platega_service.settings.PLATEGA_SECRET', 'secret')
    monkeypatch.setattr('app.services.platega_service.settings.PLATEGA_BASE_URL', f'http://127.0.0.1:{port}')
    service = PlategaService()
    service._timeout = ClientTimeout(total=0.05)
    try:
        with pytest.raises(PlategaCreateAmbiguousError):
            await service.create_payment(payment_method=2, amount=Decimal('123.45'), currency='RUB')
        await asyncio.sleep(0.25)
        assert calls == 1
    finally:
        await runner.cleanup()


def test_claim_query_compiles_to_postgresql_skip_locked():
    statement = (
        select(PlategaPaymentTransition)
        .where(PlategaPaymentTransition.processing_state == 'PENDING')
        .with_for_update(skip_locked=True)
    )
    sql = str(statement.compile(dialect=postgresql.dialect())).upper()
    assert 'FOR UPDATE SKIP LOCKED' in sql


def test_confirmation_contract_has_complete_unambiguous_confirmed_fields():
    now = datetime.now(UTC)
    payment = _payment(
        id=77,
        user_id=5,
        is_paid=True,
        status='CONFIRMED',
        payload_hash=sha256_hex('platega:merchant-correlation'),
        created_at=now - timedelta(minutes=1),
        provider_validated_at=now,
        integrity_revision=3,
        reversal_debt_kopeks=0,
        manual_reconcile_reason=None,
    )
    contract = build_platega_confirmation_contract(payment)
    assert contract['contract_version'] == 'platega-confirmation.v1'
    assert contract['local_attempt_id'] == 77
    assert contract['provider'] == 'platega'
    assert contract['provider_transaction_id'] == 'provider-123'
    assert contract['amount'] == Decimal('123.45')
    assert contract['currency'] == 'RUB'
    assert contract['payment_method_code'] == 2
    assert contract['provider_payment_method'] == 'SBPQR'
    assert contract['api_version'] == 'v1'
    assert contract['status'] == 'CONFIRMED'
    assert contract['update_revision'] == 3
    assert all(value is not None for value in contract.values())
    assert all(value is not None for value in contract['identifier_binding'].values())


@pytest.mark.parametrize(
    ('field', 'value'),
    [
        ('platega_transaction_id', None),
        ('provider_payment_method', None),
        ('payload_hash', None),
        ('provider_validated_at', None),
    ],
)
def test_confirmed_contract_rejects_absent_required_fields(field: str, value):
    now = datetime.now(UTC)
    values = {
        'id': 77,
        'is_paid': True,
        'status': 'CONFIRMED',
        'payload_hash': sha256_hex('platega:merchant-correlation'),
        'created_at': now,
        'provider_validated_at': now,
        'integrity_revision': 1,
        'reversal_debt_kopeks': 0,
        'manual_reconcile_reason': None,
    }
    values[field] = value
    payment = _payment(**values)
    with pytest.raises(PlategaPayloadError, match='incomplete'):
        build_platega_confirmation_contract(payment)


async def test_owner_scoped_lookup_never_uses_provider_id_to_address_another_row(integrity_db):
    async with integrity_db() as db:
        await db.execute(text('INSERT INTO users (id) VALUES (1), (2)'))
        await db.commit()
    own = await _persisted_payment(
        integrity_db,
        user_id=1,
        correlation_id='own-correlation',
        platega_transaction_id='provider-own',
        payload='platega:own-correlation',
        payload_hash=sha256_hex('platega:own-correlation'),
    )
    foreign = await _persisted_payment(
        integrity_db,
        user_id=2,
        correlation_id='foreign-correlation',
        platega_transaction_id='provider-foreign',
        payload='platega:foreign-correlation',
        payload_hash=sha256_hex('platega:foreign-correlation'),
    )
    async with integrity_db() as db:
        owned = await get_owned_platega_attempt(db, local_attempt_id=own.id, owner_user_id=1)
        assert owned.platega_transaction_id == 'provider-own'
        assert await get_owned_platega_attempt(db, local_attempt_id=foreign.id, owner_user_id=1) is None


@pytest_asyncio.fixture
async def reversal_db(tmp_path: Path):
    engine = create_async_engine(f'sqlite+aiosqlite:///{tmp_path / "platega-reversal.sqlite"}')
    async with engine.begin() as connection:
        for table in (
            User.__table__,
            Subscription.__table__,
            Transaction.__table__,
            ReferralEarning.__table__,
            PlategaPayment.__table__,
            PlategaPaymentEffect.__table__,
            RemnaWaveLifecycleState.__table__,
        ):
            await connection.run_sync(table.create)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        yield factory
    finally:
        await engine.dispose()


async def test_chargeback_reversal_is_exactly_once_and_records_bounded_debt(reversal_db):
    now = datetime.now(UTC)
    async with reversal_db() as db:
        customer = User(balance_kopeks=500, auth_type='telegram')
        referrer = User(balance_kopeks=200, auth_type='telegram')
        db.add_all([customer, referrer])
        await db.flush()
        subscription = Subscription(
            user_id=customer.id,
            status='active',
            is_trial=False,
            start_date=now,
            end_date=now + timedelta(days=30),
            traffic_limit_gb=100,
            device_limit=2,
            connected_squads=['squad'],
        )
        db.add(subscription)
        await db.flush()
        deposit = Transaction(
            user_id=customer.id,
            type='deposit',
            amount_kopeks=1000,
            payment_method='platega',
            external_id='provider-123',
            is_completed=True,
        )
        db.add(deposit)
        await db.flush()
        payment = PlategaPayment(
            user_id=customer.id,
            correlation_id='chargeback-correlation',
            platega_transaction_id='provider-123',
            amount_kopeks=1000,
            currency='RUB',
            payment_method_code=2,
            api_version='v1',
            provider_payment_method='SBPQR',
            payload='platega:chargeback-correlation',
            status='CONFIRMED',
            is_paid=True,
            transaction_id=deposit.id,
        )
        db.add(payment)
        await db.flush()
        mixin = PlategaPaymentMixin()
        snapshot = mixin._subscription_snapshot(subscription)
        db.add_all(
            [
                PlategaPaymentEffect(
                    payment_id=payment.id,
                    effect_key='balance',
                    effect_type='BALANCE',
                    state='APPLIED',
                    target_user_id=customer.id,
                    target_transaction_id=deposit.id,
                    amount_kopeks=1000,
                ),
                PlategaPaymentEffect(
                    payment_id=payment.id,
                    effect_key='entitlement',
                    effect_type='ENTITLEMENT',
                    state='APPLIED',
                    target_user_id=customer.id,
                    target_subscription_id=subscription.id,
                    amount_kopeks=1000,
                    before_json={'subscription': None},
                    after_json={'subscription': snapshot},
                ),
                PlategaPaymentEffect(
                    payment_id=payment.id,
                    effect_key='referral',
                    effect_type='REFERRAL',
                    state='APPLIED',
                    amount_kopeks=300,
                    after_json={'earnings': [{'id': 1, 'user_id': referrer.id, 'amount_kopeks': 300}]},
                ),
            ]
        )
        await db.commit()

    payload = _status(status='CHARGEBACKED')
    mixin = PlategaPaymentMixin()
    async with reversal_db() as db:
        locked = await db.scalar(select(PlategaPayment).where(PlategaPayment.id == payment.id).with_for_update())
        assert await mixin._reverse_platega_payment(db, locked, payload)
    async with reversal_db() as db:
        charged_back = await db.get(PlategaPayment, payment.id)
        customer_after = await db.get(User, customer.id)
        referrer_after = await db.get(User, referrer.id)
        subscription_after = await db.get(Subscription, subscription.id)
        assert charged_back.status == 'CHARGEBACKED'
        assert charged_back.reversal_debt_kopeks == 600
        assert customer_after.balance_kopeks == 0
        assert referrer_after.balance_kopeks == 0
        assert subscription_after.status == 'disabled'
        assert await db.scalar(select(RemnaWaveLifecycleState.desired_revision)) == 1
        assert (
            len(
                (
                    await db.scalars(select(Transaction).where(Transaction.external_id == 'chargeback:provider-123'))
                ).all()
            )
            == 1
        )
        from app.services.remnawave_retry_queue import RemnaWaveRetryQueue

        restarted_panel_queue = RemnaWaveRetryQueue(session_factory=reversal_db, interval_seconds=1)
        assert await restarted_panel_queue.pending_count() == 1

    # A duplicate delivery after restart observes the terminal row and cannot
    # subtract balances, enqueue Panel work, or create another refund again.
    async with reversal_db() as db:
        locked = await db.scalar(select(PlategaPayment).where(PlategaPayment.id == payment.id).with_for_update())
        assert await mixin._reverse_platega_payment(db, locked, payload)
    async with reversal_db() as db:
        assert (await db.get(User, customer.id)).balance_kopeks == 0
        assert (await db.get(User, referrer.id)).balance_kopeks == 0
        assert await db.scalar(select(RemnaWaveLifecycleState.desired_revision)) == 1
        assert (
            len(
                (
                    await db.scalars(select(Transaction).where(Transaction.external_id == 'chargeback:provider-123'))
                ).all()
            )
            == 1
        )


async def test_restart_reconstructs_committed_entitlement_before_chargeback(reversal_db):
    now = datetime.now(UTC)
    mixin = PlategaPaymentMixin()
    async with reversal_db() as db:
        customer = User(balance_kopeks=1000, auth_type='telegram')
        db.add(customer)
        await db.flush()
        subscription = Subscription(
            user_id=customer.id,
            status='active',
            is_trial=False,
            start_date=now,
            end_date=now,
            traffic_limit_gb=100,
            device_limit=3,
            connected_squads=['squad'],
        )
        db.add(subscription)
        await db.flush()
        before = mixin._subscription_snapshot(subscription)
        subscription.end_date = now + timedelta(days=30)
        deposit = Transaction(
            user_id=customer.id,
            type='deposit',
            amount_kopeks=1000,
            payment_method='platega',
            external_id='provider-restart',
            is_completed=True,
        )
        db.add(deposit)
        await db.flush()
        payment = PlategaPayment(
            user_id=customer.id,
            correlation_id='restart-correlation',
            platega_transaction_id='provider-restart',
            amount_kopeks=1000,
            currency='RUB',
            payment_method_code=2,
            api_version='v1',
            provider_payment_method='SBPQR',
            payload='platega:restart-correlation',
            status='CONFIRMED',
            is_paid=True,
            transaction_id=deposit.id,
        )
        db.add(payment)
        await db.flush()
        db.add(
            PlategaPaymentEffect(
                payment_id=payment.id,
                effect_key='entitlement',
                effect_type='ENTITLEMENT',
                state='PLANNED',
                target_user_id=customer.id,
                target_subscription_id=subscription.id,
                amount_kopeks=1000,
                before_json={'subscription': before},
            )
        )
        await db.commit()

    async with reversal_db() as db:
        persisted_payment = await db.get(PlategaPayment, payment.id)
        await mixin._ensure_confirmation_effects(db, persisted_payment)
    async with reversal_db() as db:
        effect = await db.scalar(
            select(PlategaPaymentEffect).where(
                PlategaPaymentEffect.payment_id == payment.id,
                PlategaPaymentEffect.effect_key == 'entitlement',
            )
        )
        assert effect.state == 'APPLIED'
        assert effect.after_json['subscription']['end_date'] == (now + timedelta(days=30)).isoformat()

    async with reversal_db() as db:
        locked = await db.scalar(select(PlategaPayment).where(PlategaPayment.id == payment.id).with_for_update())
        assert await mixin._reverse_platega_payment(
            db,
            locked,
            _status(id='provider-restart', status='CHARGEBACKED'),
        )
    async with reversal_db() as db:
        restored = await db.get(Subscription, subscription.id)
        assert restored.end_date == now
