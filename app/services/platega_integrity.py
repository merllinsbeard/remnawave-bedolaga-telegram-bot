"""Durable integrity boundary for Platega observations.

No function in this module creates a provider transaction. Callback and status
payloads must be fully bound to a persisted attempt before a transition can be
processed.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

import structlog
from sqlalchemy import func, or_, select, text, update
from sqlalchemy.dialects.postgresql import insert as postgresql_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.config import settings
from app.database.database import AsyncSessionLocal
from app.database.models import PlategaPayment, PlategaPaymentEvent, PlategaPaymentTransition


logger = structlog.get_logger(__name__)

OFFICIAL_STATUSES = frozenset({'PENDING', 'INPROGRESS', 'CONFIRMED', 'CANCELED', 'CHARGEBACKED'})
TERMINAL_STATUSES = frozenset({'CANCELED', 'CHARGEBACKED'})


class PlategaIntegrityError(ValueError):
    """Observation cannot safely be associated with a persisted attempt."""


class PlategaAuthenticationError(PlategaIntegrityError):
    """Callback authentication headers are missing, ambiguous, or invalid."""


class PlategaPayloadError(PlategaIntegrityError):
    """Callback or status JSON violates the strict provider contract."""


class PlategaTransientError(RuntimeError):
    """Processing may converge on a later reconciliation attempt."""


@dataclass(frozen=True)
class RecordedObservation:
    event_id: int
    transition_id: int
    duplicate_event: bool
    transition_state: str


@dataclass(frozen=True)
class ClaimedTransition:
    transition_id: int
    payment_id: int
    provider_transaction_id: str
    status: str
    lock_token: str
    attempts: int


async def get_owned_platega_attempt(
    db: AsyncSession,
    *,
    local_attempt_id: int,
    owner_user_id: int,
) -> PlategaPayment | None:
    """Resolve only a local primary key within the authenticated owner scope."""

    return await db.scalar(
        select(PlategaPayment).where(
            PlategaPayment.id == local_attempt_id,
            PlategaPayment.user_id == owner_user_id,
        )
    )


def build_platega_confirmation_contract(payment: PlategaPayment) -> dict[str, Any]:
    """Build the complete Cabinet/MiniApp confirmation contract, version 1."""

    required = {
        'local attempt id': payment.id,
        'provider transaction id': payment.platega_transaction_id,
        'currency': payment.currency,
        'provider payment method': payment.provider_payment_method,
        'API version': payment.api_version,
        'merchant payload hash': payment.payload_hash,
        'created_at': payment.created_at,
        'verified_at': payment.provider_validated_at,
    }
    missing = [name for name, value in required.items() if value is None or value == '']
    if missing:
        raise PlategaPayloadError('confirmation contract incomplete: ' + ', '.join(missing))
    if payment.status not in OFFICIAL_STATUSES:
        raise PlategaPayloadError('confirmation contract has unsupported status')
    expected_payload_hash = sha256_hex(payment.payload or '')
    payload_bound = bool(payment.payload and hmac.compare_digest(payment.payload_hash, expected_payload_hash))
    identifier_bound = bool(payment.platega_transaction_id and payment.provider_validated_at)
    if not identifier_bound or not payload_bound:
        raise PlategaPayloadError('confirmation contract binding is incomplete')

    if payment.status == 'CHARGEBACKED':
        terminal_reversal_state = (
            'CHARGEBACKED_COMPLETE'
            if not payment.reversal_debt_kopeks and not payment.manual_reconcile_reason
            else 'CHARGEBACKED_PARTIAL_MANUAL'
        )
    elif payment.status == 'CANCELED':
        terminal_reversal_state = 'CANCELED'
    else:
        terminal_reversal_state = 'NONE'

    return {
        'contract_version': 'platega-confirmation.v1',
        'local_attempt_id': int(payment.id),
        'provider': 'platega',
        'provider_transaction_id': str(payment.platega_transaction_id),
        'amount': _expected_amount(payment),
        'amount_kopeks': int(payment.amount_kopeks),
        'currency': payment.currency.upper(),
        'payment_method_code': int(payment.payment_method_code),
        'provider_payment_method': str(payment.provider_payment_method),
        'api_version': payment.api_version,
        'status': payment.status,
        'is_paid': bool(payment.is_paid),
        'terminal_reversal_state': terminal_reversal_state,
        'identifier_binding': {
            'local_id_addressed': True,
            'provider_transaction_id_bound': identifier_bound,
            'merchant_payload_bound': payload_bound,
            'merchant_payload_sha256': payment.payload_hash,
        },
        'created_at': payment.created_at,
        'verified_at': payment.provider_validated_at,
        'update_revision': int(payment.integrity_revision or 0),
    }


def _reject_json_constant(value: str) -> None:
    raise PlategaPayloadError(f'non-finite JSON number: {value}')


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise PlategaPayloadError(f'duplicate JSON key: {key}')
        result[key] = value
    return result


def parse_strict_json(raw_body: bytes, *, max_bytes: int | None = None) -> dict[str, Any]:
    """Decode a single JSON object while rejecting duplicate keys and NaN."""

    limit = max_bytes if max_bytes is not None else settings.PLATEGA_WEBHOOK_MAX_BODY_BYTES
    if not raw_body or not raw_body.strip():
        raise PlategaPayloadError('empty JSON body')
    if len(raw_body) > limit:
        raise PlategaPayloadError('JSON body too large')
    try:
        text = raw_body.decode('utf-8', errors='strict')
    except UnicodeDecodeError as error:
        raise PlategaPayloadError('JSON body is not UTF-8') from error
    try:
        payload = json.loads(
            text,
            object_pairs_hook=_strict_object,
            parse_float=Decimal,
            parse_int=Decimal,
            parse_constant=_reject_json_constant,
        )
    except PlategaPayloadError:
        raise
    except (json.JSONDecodeError, TypeError, ValueError) as error:
        raise PlategaPayloadError('malformed JSON body') from error
    if not isinstance(payload, dict):
        raise PlategaPayloadError('JSON body must be an object')
    return payload


def _single_header(raw_headers: list[tuple[bytes, bytes]], name: bytes) -> str:
    values = [value for key, value in raw_headers if key.lower() == name.lower()]
    if len(values) != 1:
        raise PlategaAuthenticationError(f'{name.decode()} header must occur exactly once')
    try:
        value = values[0].decode('latin-1').strip()
    except UnicodeDecodeError as error:  # pragma: no cover - latin-1 is total
        raise PlategaAuthenticationError(f'invalid {name.decode()} header') from error
    if not value or ',' in value or '\r' in value or '\n' in value:
        raise PlategaAuthenticationError(f'ambiguous {name.decode()} header')
    return value


def authenticate_callback_headers(
    raw_headers: list[tuple[bytes, bytes]],
    *,
    expected_merchant_id: str,
    expected_secret: str,
) -> None:
    """Validate the official shared-secret header pair in constant time."""

    merchant_id = _single_header(raw_headers, b'x-merchantid')
    secret = _single_header(raw_headers, b'x-secret')
    merchant_ok = hmac.compare_digest(merchant_id.encode(), expected_merchant_id.encode())
    secret_ok = hmac.compare_digest(secret.encode(), expected_secret.encode())
    if not (merchant_ok and secret_ok):
        raise PlategaAuthenticationError('invalid callback credentials')


def sha256_hex(value: bytes | str) -> str:
    raw = value.encode() if isinstance(value, str) else value
    return hashlib.sha256(raw).hexdigest()


def canonical_json_sha256(payload: dict[str, Any]) -> str:
    def default(value: Any) -> str:
        if isinstance(value, Decimal):
            return format(value, 'f')
        raise TypeError

    encoded = json.dumps(payload, sort_keys=True, separators=(',', ':'), default=default).encode()
    return sha256_hex(encoded)


def merchant_id_hash(merchant_id: str) -> str:
    return sha256_hex(merchant_id.strip())


@asynccontextmanager
async def serialize_platega_payment(
    db: AsyncSession,
    payment_id: int,
) -> AsyncIterator[None]:
    """Serialize one payment across commits made by legacy business services.

    The finalization path calls existing services that commit internally. A row
    lock therefore cannot protect the whole confirmation/chargeback sequence.
    PostgreSQL session advisory locks stay held on this dedicated connection
    across those commits and are released automatically if the process dies.
    """

    bind = db.bind
    if bind is None or bind.dialect.name != 'postgresql':
        yield
        return
    if not isinstance(bind, AsyncEngine):  # pragma: no cover - production bind invariant
        raise PlategaTransientError('async database engine is unavailable for payment serialization')

    lock_key = int.from_bytes(
        hashlib.sha256(f'platega-payment:{payment_id}'.encode()).digest()[:8],
        byteorder='big',
        signed=True,
    )
    async with bind.connect() as lock_connection:
        acquired = await lock_connection.scalar(
            text('SELECT pg_try_advisory_lock(:lock_key)'),
            {'lock_key': lock_key},
        )
        if not acquired:
            raise PlategaTransientError('payment is already being reconciled')
        try:
            yield
        finally:
            try:
                await lock_connection.execute(
                    text('SELECT pg_advisory_unlock(:lock_key)'),
                    {'lock_key': lock_key},
                )
            except Exception:
                # Closing the dedicated connection also releases a session lock.
                logger.exception('Failed to explicitly release Platega advisory lock')


def _require(payload: dict[str, Any], key: str) -> Any:
    if key not in payload:
        raise PlategaPayloadError(f'missing required field: {key}')
    return payload[key]


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise PlategaPayloadError(f'invalid {field}')
    return value.strip()


def _status(value: Any) -> str:
    status = _text(value, 'status').upper()
    if status not in OFFICIAL_STATUSES:
        raise PlategaPayloadError('unsupported status')
    return status


def _decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool):
        raise PlategaPayloadError(f'invalid {field}')
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise PlategaPayloadError(f'invalid {field}') from error
    if not result.is_finite():
        raise PlategaPayloadError(f'invalid {field}')
    return result


def _expected_amount(payment: PlategaPayment) -> Decimal:
    return Decimal(payment.amount_kopeks) / Decimal(100)


def _validate_common_binding(
    payment: PlategaPayment,
    *,
    transaction_id: Any,
    amount: Any,
    currency: Any,
    payload_token: Any,
) -> None:
    observed_id = _text(transaction_id, 'id')
    if not payment.platega_transaction_id or not hmac.compare_digest(
        observed_id.encode(), payment.platega_transaction_id.encode()
    ):
        raise PlategaPayloadError('provider transaction id mismatch')
    if _decimal(amount, 'amount') != _expected_amount(payment):
        raise PlategaPayloadError('amount mismatch')
    observed_currency = _text(currency, 'currency').upper()
    if not hmac.compare_digest(observed_currency.encode(), payment.currency.upper().encode()):
        raise PlategaPayloadError('currency mismatch')
    observed_payload = _text(payload_token, 'payload')
    expected_payload = payment.payload or ''
    if not expected_payload or not hmac.compare_digest(observed_payload.encode(), expected_payload.encode()):
        raise PlategaPayloadError('merchant payload mismatch')


def validate_callback_payload(payment: PlategaPayment, payload: dict[str, Any]) -> str:
    """Validate every official callback field against the persisted attempt."""

    _validate_common_binding(
        payment,
        transaction_id=_require(payload, 'id'),
        amount=_require(payload, 'amount'),
        currency=_require(payload, 'currency'),
        payload_token=_require(payload, 'payload'),
    )
    observed_method = _decimal(_require(payload, 'paymentMethod'), 'paymentMethod')
    if observed_method != Decimal(payment.payment_method_code):
        raise PlategaPayloadError('payment method mismatch')
    if payment.api_version not in {'v1', 'v2'}:
        raise PlategaPayloadError('persisted API version is invalid')
    return _status(_require(payload, 'status'))


def validate_status_payload(
    payment: PlategaPayment,
    payload: dict[str, Any],
    *,
    expected_merchant_id: str,
    expected_method_identifier: str | None,
) -> str:
    """Validate GET /transaction/{id}; exact ID is mandatory, with no fallback."""

    details = _require(payload, 'paymentDetails')
    if not isinstance(details, dict):
        raise PlategaPayloadError('invalid paymentDetails')
    _validate_common_binding(
        payment,
        transaction_id=_require(payload, 'id'),
        amount=_require(details, 'amount'),
        currency=_require(details, 'currency'),
        payload_token=_require(payload, 'payload'),
    )
    observed_method = _text(_require(payload, 'paymentMethod'), 'paymentMethod').upper()
    expected_method = (payment.provider_payment_method or expected_method_identifier or '').upper()
    if not expected_method:
        raise PlategaPayloadError('payment method identifier is not configured')
    if not hmac.compare_digest(observed_method.encode(), expected_method.encode()):
        raise PlategaPayloadError('payment method mismatch')

    merchant_keys = [key for key in ('merchantId', 'mechantId') if key in payload]
    if len(merchant_keys) != 1:
        raise PlategaPayloadError('missing or ambiguous merchant id')
    observed_merchant = _text(payload[merchant_keys[0]], merchant_keys[0])
    expected_hash = payment.merchant_id_hash or merchant_id_hash(expected_merchant_id)
    if not hmac.compare_digest(merchant_id_hash(observed_merchant), expected_hash):
        raise PlategaPayloadError('merchant id mismatch')
    if payment.api_version not in {'v1', 'v2'}:
        raise PlategaPayloadError('persisted API version is invalid')
    return _status(_require(payload, 'status'))


def redact_observation(payload: dict[str, Any]) -> dict[str, Any]:
    details = payload.get('paymentDetails') if isinstance(payload.get('paymentDetails'), dict) else {}
    return {
        'id_hash': sha256_hex(str(payload.get('id', ''))),
        'status': str(payload.get('status', '')).upper(),
        'amount': str(payload.get('amount', details.get('amount', ''))),
        'currency': str(payload.get('currency', details.get('currency', ''))).upper(),
        'payment_method': str(payload.get('paymentMethod', '')),
        'payload_hash': sha256_hex(str(payload.get('payload', ''))),
    }


def transition_allowed(current: str, observed: str) -> bool:
    """Monotonic provider state machine; chargeback is always final."""

    current = current.upper()
    observed = observed.upper()
    if current not in OFFICIAL_STATUSES or observed not in OFFICIAL_STATUSES:
        return False
    if current == observed:
        return True
    allowed = {
        'PENDING': {'INPROGRESS', 'CONFIRMED', 'CANCELED', 'CHARGEBACKED'},
        'INPROGRESS': {'CONFIRMED', 'CANCELED', 'CHARGEBACKED'},
        'CONFIRMED': {'CHARGEBACKED'},
        'CANCELED': {'CHARGEBACKED'},
        'CHARGEBACKED': set(),
    }
    return observed in allowed[current]


async def record_observation(
    db: AsyncSession,
    *,
    payment: PlategaPayment,
    payload: dict[str, Any],
    source: str,
    raw_body_sha256: str,
    status: str,
) -> RecordedObservation:
    """Expand-only inbox write with unique delivery and transition identities."""

    transaction_id = str(payload['id']).strip()
    event_identity = sha256_hex(f'{source}:{transaction_id}:{raw_body_sha256}')
    transition_identity = sha256_hex(f'{transaction_id}:{status}')
    event_values = {
        'payment_id': payment.id,
        'provider_transaction_id': transaction_id,
        'source': source,
        'status': status,
        'event_identity': event_identity,
        'transition_identity': transition_identity,
        'raw_body_sha256': raw_body_sha256,
        'redacted_metadata': redact_observation(payload),
        'received_at': datetime.now(UTC),
    }
    dialect = db.bind.dialect.name if db.bind is not None else ''
    duplicate_event = False
    if dialect in {'postgresql', 'sqlite'}:
        insert_factory = postgresql_insert if dialect == 'postgresql' else sqlite_insert
        statement = insert_factory(PlategaPaymentEvent).values(**event_values)
        statement = statement.on_conflict_do_nothing(index_elements=['event_identity']).returning(
            PlategaPaymentEvent.id
        )
        event_id = (await db.execute(statement)).scalar_one_or_none()
        if event_id is None:
            duplicate_event = True
            event_id = await db.scalar(
                select(PlategaPaymentEvent.id).where(PlategaPaymentEvent.event_identity == event_identity)
            )
    else:  # pragma: no cover - supported deployments are PostgreSQL/SQLite
        existing = await db.scalar(
            select(PlategaPaymentEvent.id).where(PlategaPaymentEvent.event_identity == event_identity)
        )
        if existing is None:
            event = PlategaPaymentEvent(**event_values)
            db.add(event)
            await db.flush()
            event_id = event.id
        else:
            duplicate_event = True
            event_id = existing
    if event_id is None:  # pragma: no cover - defensive DB invariant
        raise PlategaTransientError('event insert did not return an identity')

    transition_values = {
        'payment_id': payment.id,
        'first_event_id': event_id,
        'provider_transaction_id': transaction_id,
        'status': status,
        'transition_identity': transition_identity,
        'processing_state': 'PENDING',
        'attempts': 0,
        'next_attempt_at': datetime.now(UTC),
    }
    if dialect in {'postgresql', 'sqlite'}:
        insert_factory = postgresql_insert if dialect == 'postgresql' else sqlite_insert
        statement = insert_factory(PlategaPaymentTransition).values(**transition_values)
        statement = statement.on_conflict_do_nothing(index_elements=['transition_identity']).returning(
            PlategaPaymentTransition.id
        )
        transition_id = (await db.execute(statement)).scalar_one_or_none()
    else:  # pragma: no cover
        transition_id = await db.scalar(
            select(PlategaPaymentTransition.id).where(
                PlategaPaymentTransition.transition_identity == transition_identity
            )
        )
        if transition_id is None:
            transition = PlategaPaymentTransition(**transition_values)
            db.add(transition)
            await db.flush()
            transition_id = transition.id
    if transition_id is None:
        transition_id = await db.scalar(
            select(PlategaPaymentTransition.id).where(
                PlategaPaymentTransition.transition_identity == transition_identity
            )
        )
    transition_state = await db.scalar(
        select(PlategaPaymentTransition.processing_state).where(PlategaPaymentTransition.id == transition_id)
    )
    await db.commit()
    return RecordedObservation(
        event_id=int(event_id),
        transition_id=int(transition_id),
        duplicate_event=duplicate_event,
        transition_state=str(transition_state),
    )


async def claim_next_transition(db: AsyncSession) -> ClaimedTransition | None:
    """Claim with PostgreSQL SKIP LOCKED and a revision-like opaque token."""

    now = datetime.now(UTC)
    stale_before = now - timedelta(seconds=settings.PLATEGA_INTEGRITY_LOCK_TIMEOUT_SECONDS)
    candidate = await db.scalar(
        select(PlategaPaymentTransition)
        .where(
            PlategaPaymentTransition.processing_state.in_(['PENDING', 'RETRY', 'PROCESSING']),
            or_(
                PlategaPaymentTransition.next_attempt_at.is_(None),
                PlategaPaymentTransition.next_attempt_at <= now,
            ),
            or_(
                PlategaPaymentTransition.locked_at.is_(None),
                PlategaPaymentTransition.locked_at < stale_before,
            ),
        )
        .order_by(PlategaPaymentTransition.created_at, PlategaPaymentTransition.id)
        .with_for_update(skip_locked=True)
        .limit(1)
    )
    if candidate is None:
        await db.rollback()
        return None
    token = uuid.uuid4().hex
    candidate.processing_state = 'PROCESSING'
    candidate.locked_at = now
    candidate.lock_token = token
    candidate.attempts += 1
    await db.commit()
    return ClaimedTransition(
        transition_id=candidate.id,
        payment_id=candidate.payment_id,
        provider_transaction_id=candidate.provider_transaction_id,
        status=candidate.status,
        lock_token=token,
        attempts=candidate.attempts,
    )


async def mark_transition_processed(db: AsyncSession, claim: ClaimedTransition) -> bool:
    result = await db.execute(
        update(PlategaPaymentTransition)
        .where(
            PlategaPaymentTransition.id == claim.transition_id,
            PlategaPaymentTransition.lock_token == claim.lock_token,
            PlategaPaymentTransition.processing_state == 'PROCESSING',
        )
        .values(
            processing_state='PROCESSED',
            processed_at=datetime.now(UTC),
            locked_at=None,
            lock_token=None,
            last_error=None,
        )
    )
    await db.commit()
    return bool(result.rowcount)


async def mark_recorded_transition_processed(db: AsyncSession, transition_id: int) -> bool:
    """Complete an unclaimed transition handled synchronously by a webhook."""

    result = await db.execute(
        update(PlategaPaymentTransition)
        .where(
            PlategaPaymentTransition.id == transition_id,
            PlategaPaymentTransition.processing_state.in_(['PENDING', 'RETRY']),
            PlategaPaymentTransition.lock_token.is_(None),
        )
        .values(
            processing_state='PROCESSED',
            processed_at=datetime.now(UTC),
            last_error=None,
        )
    )
    await db.commit()
    return bool(result.rowcount)


async def mark_transition_retry(db: AsyncSession, claim: ClaimedTransition, error: str) -> bool:
    delay = min(2 ** min(claim.attempts, 12), settings.PLATEGA_INTEGRITY_MAX_BACKOFF_SECONDS)
    result = await db.execute(
        update(PlategaPaymentTransition)
        .where(
            PlategaPaymentTransition.id == claim.transition_id,
            PlategaPaymentTransition.lock_token == claim.lock_token,
            PlategaPaymentTransition.processing_state == 'PROCESSING',
        )
        .values(
            processing_state='RETRY',
            next_attempt_at=datetime.now(UTC) + timedelta(seconds=delay),
            locked_at=None,
            lock_token=None,
            last_error=error[:2000],
        )
    )
    await db.commit()
    return bool(result.rowcount)


async def pending_transition_count(db: AsyncSession) -> int:
    return int(
        await db.scalar(
            select(func.count(PlategaPaymentTransition.id)).where(
                PlategaPaymentTransition.processing_state.in_(['PENDING', 'RETRY', 'PROCESSING'])
            )
        )
        or 0
    )


class PlategaIntegrityWorker:
    """Restart-safe reconciler for observations persisted before side effects."""

    def __init__(
        self,
        payment_service: Any,
        *,
        session_factory: async_sessionmaker[AsyncSession] = AsyncSessionLocal,
        interval_seconds: int | None = None,
    ) -> None:
        self._payment_service = payment_service
        self._session_factory = session_factory
        self._interval = interval_seconds or settings.PLATEGA_INTEGRITY_RETRY_INTERVAL_SECONDS
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        if not settings.is_platega_reconciliation_configured():
            return
        self._task = asyncio.create_task(self._run(), name='platega-integrity-reconciler')

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass
        self._task = None

    async def run_once(self) -> bool:
        async with self._session_factory() as db:
            claim = await claim_next_transition(db)
        if claim is None:
            return False
        try:
            async with self._session_factory() as db:
                processed = await self._payment_service.reconcile_platega_transition(db, claim)
            if not processed:
                raise PlategaTransientError('transition did not converge')
        except Exception as error:
            logger.warning(
                'Platega transition reconciliation deferred',
                transition_id=claim.transition_id,
                error=str(error),
            )
            async with self._session_factory() as db:
                await mark_transition_retry(db, claim, str(error))
            return True
        async with self._session_factory() as db:
            await mark_transition_processed(db, claim)
        return True

    async def _run(self) -> None:
        while True:
            try:
                progressed = await self.run_once()
                if not progressed:
                    await asyncio.sleep(self._interval)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception('Platega reconciliation loop failed')
                await asyncio.sleep(self._interval)
