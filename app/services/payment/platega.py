"""Mixin для интеграции платежей Platega."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from decimal import Decimal
from importlib import import_module
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database.models import (
    GuestPurchase,
    GuestPurchaseStatus,
    PaymentMethod,
    PlategaPaymentEffect,
    ReferralEarning,
    Subscription,
    SubscriptionStatus,
    Transaction,
    TransactionType,
    User,
)
from app.services.platega_integrity import (
    OFFICIAL_STATUSES,
    ClaimedTransition,
    PlategaPayloadError,
    canonical_json_sha256,
    mark_recorded_transition_processed,
    merchant_id_hash,
    record_observation,
    serialize_platega_payment,
    sha256_hex,
    transition_allowed,
    validate_callback_payload,
    validate_status_payload,
)
from app.services.platega_service import PlategaCreateAmbiguousError, PlategaService
from app.utils.payment_logger import payment_logger as logger
from app.utils.user_utils import format_referrer_info


class PlategaPaymentMixin:
    """Логика создания и обработки платежей Platega."""

    _SUCCESS_STATUSES = {'CONFIRMED'}
    _FAILED_STATUSES = {'FAILED', 'CANCELED', 'EXPIRED'}
    _PENDING_STATUSES = {'PENDING', 'INPROGRESS'}

    async def create_platega_payment(
        self,
        db: AsyncSession,
        *,
        user_id: int | None,
        amount_kopeks: int,
        description: str,
        language: str,
        payment_method_code: int,
        return_url: str | None = None,
        failed_url: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        service: PlategaService | None = getattr(self, 'platega_service', None)
        if not service or not service.is_configured:
            logger.error('Platega сервис не инициализирован')
            return None

        if amount_kopeks < settings.PLATEGA_MIN_AMOUNT_KOPEKS:
            logger.warning(
                'Сумма Platega меньше минимальной: <',
                amount_kopeks=amount_kopeks,
                PLATEGA_MIN_AMOUNT_KOPEKS=settings.PLATEGA_MIN_AMOUNT_KOPEKS,
            )
            return None

        if amount_kopeks > settings.PLATEGA_MAX_AMOUNT_KOPEKS:
            logger.warning(
                'Сумма Platega больше максимальной: >',
                amount_kopeks=amount_kopeks,
                PLATEGA_MAX_AMOUNT_KOPEKS=settings.PLATEGA_MAX_AMOUNT_KOPEKS,
            )
            return None

        correlation_id = uuid.uuid4().hex
        payload_token = f'platega:{correlation_id}'

        amount_value = Decimal(amount_kopeks) / Decimal(100)

        effective_return_url = return_url or settings.get_platega_return_url()
        effective_failed_url = failed_url or settings.get_platega_failed_url()

        payment_module = import_module('app.services.payment_service')
        api_version = getattr(service, 'api_version', settings.PLATEGA_API_VERSION)
        provider_method = settings.get_platega_method_identifier(payment_method_code)
        create_body = {
            'api_version': api_version,
            'payment_method': payment_method_code,
            'amount_kopeks': amount_kopeks,
            'currency': settings.PLATEGA_CURRENCY.upper(),
            'payload': payload_token,
        }
        persisted_metadata = {
            **(metadata or {}),
            'language': language,
            'selected_method': payment_method_code,
        }
        payment = await payment_module.create_platega_payment(
            db,
            user_id=user_id,
            amount_kopeks=amount_kopeks,
            currency=settings.PLATEGA_CURRENCY.upper(),
            description=description,
            status='PENDING',
            payment_method_code=payment_method_code,
            correlation_id=correlation_id,
            platega_transaction_id=None,
            redirect_url=None,
            return_url=effective_return_url,
            failed_url=effective_failed_url,
            payload=payload_token,
            api_version=api_version,
            provider_payment_method=provider_method,
            merchant_id_hash=merchant_id_hash(getattr(service, 'merchant_id', '') or ''),
            payload_hash=sha256_hex(payload_token),
            create_request_hash=canonical_json_sha256(create_body),
            create_state='CREATE_PENDING',
            create_attempted_at=datetime.now(UTC),
            metadata=persisted_metadata,
        )

        try:
            response = await service.create_payment(
                payment_method=payment_method_code,
                amount=amount_value,
                currency=settings.PLATEGA_CURRENCY,
                description=description,
                return_url=effective_return_url,
                failed_url=effective_failed_url,
                payload=payload_token,
            )
        except PlategaCreateAmbiguousError as error:
            payment.create_state = 'AMBIGUOUS_CREATE'
            payment.manual_reconcile_reason = str(error)
            payment.updated_at = datetime.now(UTC)
            await db.commit()
            logger.error(
                'Platega create outcome is ambiguous; automatic POST retry is forbidden',
                payment_id=payment.id,
            )
            return None
        except Exception as error:  # pragma: no cover - safety boundary
            payment.create_state = 'AMBIGUOUS_CREATE'
            payment.manual_reconcile_reason = f'unexpected create failure: {error}'
            payment.updated_at = datetime.now(UTC)
            await db.commit()
            logger.exception('Ошибка Platega при создании платежа', error=error)
            return None

        if not response:
            payment.create_state = 'CREATE_FAILED'
            payment.manual_reconcile_reason = 'provider rejected create request'
            payment.updated_at = datetime.now(UTC)
            await db.commit()
            logger.error('Platega вернул пустой ответ при создании платежа')
            return None

        transaction_id_raw = response.get('transactionId') or response.get('id')
        transaction_id = str(transaction_id_raw).strip() if transaction_id_raw is not None else ''
        redirect_url = PlategaService.parse_redirect_url(response)
        status = str(response.get('status') or 'PENDING').upper()
        expires_at = PlategaService.parse_expires_at(response.get('expiresIn'))
        if not transaction_id or not redirect_url or status not in OFFICIAL_STATUSES:
            payment.create_state = 'AMBIGUOUS_CREATE'
            payment.manual_reconcile_reason = 'create response missing a required transaction field'
            payment.metadata_json = {
                **persisted_metadata,
                'create_response': {
                    'transaction_id_hash': sha256_hex(transaction_id),
                    'status': status,
                    'has_redirect': bool(redirect_url),
                },
            }
            payment.updated_at = datetime.now(UTC)
            await db.commit()
            logger.error('Platega create response is incomplete; manual exact-id reconciliation required')
            return None

        payment.platega_transaction_id = transaction_id
        payment.redirect_url = redirect_url
        payment.status = status
        payment.expires_at = expires_at
        payment.create_state = 'CREATED'
        payment.create_completed_at = datetime.now(UTC)
        payment.manual_reconcile_reason = None
        payment.metadata_json = {
            **persisted_metadata,
            'create_response': {
                'transaction_id_hash': sha256_hex(transaction_id),
                'status': status,
                'has_redirect': True,
            },
        }
        payment.updated_at = datetime.now(UTC)
        await db.commit()
        await db.refresh(payment)

        logger.info(
            'Создан Platega платеж для пользователя (метод , сумма ₽)',
            transaction_id=transaction_id or payment.id,
            user_id=user_id,
            payment_method_code=payment_method_code,
            amount_value=str(amount_value),
        )

        return {
            'local_payment_id': payment.id,
            'transaction_id': transaction_id,
            'redirect_url': redirect_url,
            'status': status,
            'expires_at': expires_at,
            'correlation_id': correlation_id,
            'payload': payload_token,
        }

    async def process_platega_webhook(
        self,
        db: AsyncSession,
        payload: dict[str, Any],
        *,
        raw_body_sha256: str | None = None,
    ) -> bool:
        """Persist an authenticated callback, then cross-check provider status."""

        payment_module = import_module('app.services.payment_service')
        transaction_id = str(payload.get('id') or '').strip()
        if not transaction_id:
            logger.warning('Platega webhook missing exact transaction id')
            return False
        payment = await payment_module.get_platega_payment_by_transaction_id(db, transaction_id)
        if payment is None:
            logger.warning('Platega webhook: платеж не найден', transaction_id=transaction_id)
            return False
        try:
            callback_status = validate_callback_payload(payment, payload)
        except PlategaPayloadError as error:
            logger.warning('Platega callback binding rejected', payment_id=payment.id, reason=str(error))
            return False

        callback_record = await record_observation(
            db,
            payment=payment,
            payload=payload,
            source='callback',
            raw_body_sha256=raw_body_sha256 or canonical_json_sha256(payload),
            status=callback_status,
        )
        if callback_record.transition_state == 'PROCESSED':
            return True

        service: PlategaService | None = getattr(self, 'platega_service', None)
        if service is None:
            logger.warning('Platega callback persisted; provider cross-check unavailable', payment_id=payment.id)
            return False
        remote_payload = await service.get_transaction(transaction_id)
        if remote_payload is None:
            logger.warning('Platega callback persisted; status cross-check deferred', payment_id=payment.id)
            return False
        try:
            remote_status = validate_status_payload(
                payment,
                remote_payload,
                expected_merchant_id=service.merchant_id or '',
                expected_method_identifier=settings.get_platega_method_identifier(payment.payment_method_code),
            )
        except PlategaPayloadError as error:
            payment.manual_reconcile_reason = f'status cross-check rejected: {error}'
            await db.commit()
            logger.warning('Platega status binding rejected', payment_id=payment.id, reason=str(error))
            return False

        remote_record = await record_observation(
            db,
            payment=payment,
            payload=remote_payload,
            source='status',
            raw_body_sha256=canonical_json_sha256(remote_payload),
            status=remote_status,
        )
        processed = await self._apply_platega_transition(db, payment.id, remote_status, remote_payload)
        if processed:
            await mark_recorded_transition_processed(db, remote_record.transition_id)
            # The callback transition is evidence of a delivery. If it was stale,
            # the authoritative GET still reconciled it safely.
            await mark_recorded_transition_processed(db, callback_record.transition_id)
        return processed

    async def get_platega_payment_status(
        self,
        db: AsyncSession,
        local_payment_id: int,
    ) -> dict[str, Any] | None:
        payment_module = import_module('app.services.payment_service')
        payment = await payment_module.get_platega_payment_by_id(db, local_payment_id)
        if not payment:
            return None

        service: PlategaService | None = getattr(self, 'platega_service', None)
        remote_payload: dict[str, Any] | None = None

        if service and payment.platega_transaction_id:
            try:
                remote_payload = await service.get_transaction(payment.platega_transaction_id)
            except Exception as error:  # pragma: no cover - network errors
                logger.error(
                    'Ошибка Platega при получении транзакции',
                    platega_transaction_id=payment.platega_transaction_id,
                    error=error,
                )

        if remote_payload:
            try:
                remote_status = validate_status_payload(
                    payment,
                    remote_payload,
                    expected_merchant_id=service.merchant_id or '',
                    expected_method_identifier=settings.get_platega_method_identifier(payment.payment_method_code),
                )
                record = await record_observation(
                    db,
                    payment=payment,
                    payload=remote_payload,
                    source='status',
                    raw_body_sha256=canonical_json_sha256(remote_payload),
                    status=remote_status,
                )
                if await self._apply_platega_transition(db, payment.id, remote_status, remote_payload):
                    await mark_recorded_transition_processed(db, record.transition_id)
                payment = await payment_module.get_platega_payment_by_id(db, local_payment_id)
            except PlategaPayloadError as error:
                payment.manual_reconcile_reason = f'status validation failed: {error}'
                await db.commit()
                remote_payload = None

        return {
            'payment': payment,
            'status': payment.status,
            'is_paid': payment.is_paid,
            'remote': remote_payload,
        }

    async def reconcile_platega_transition(self, db: AsyncSession, claim: ClaimedTransition) -> bool:
        """Reconcile a durable transition through its exact provider id."""

        payment_module = import_module('app.services.payment_service')
        payment = await payment_module.get_platega_payment_by_id(db, claim.payment_id)
        if payment is None or payment.platega_transaction_id != claim.provider_transaction_id:
            return False
        service: PlategaService | None = getattr(self, 'platega_service', None)
        if service is None:
            return False
        remote = await service.get_transaction(claim.provider_transaction_id)
        if remote is None:
            return False
        status = validate_status_payload(
            payment,
            remote,
            expected_merchant_id=service.merchant_id or '',
            expected_method_identifier=settings.get_platega_method_identifier(payment.payment_method_code),
        )
        record = await record_observation(
            db,
            payment=payment,
            payload=remote,
            source='status',
            raw_body_sha256=canonical_json_sha256(remote),
            status=status,
        )
        processed = await self._apply_platega_transition(db, payment.id, status, remote)
        if processed and record.transition_id != claim.transition_id:
            await mark_recorded_transition_processed(db, record.transition_id)
        return processed

    async def reconcile_ambiguous_platega_create(
        self,
        db: AsyncSession,
        *,
        local_payment_id: int,
        exact_provider_transaction_id: str,
    ) -> bool:
        """Bind a lost create only through an operator-supplied exact provider id."""

        payment_module = import_module('app.services.payment_service')
        payment = await payment_module.get_platega_payment_by_id(db, local_payment_id)
        if payment is None or payment.create_state != 'AMBIGUOUS_CREATE':
            return False
        exact_id = exact_provider_transaction_id.strip()
        if not exact_id or payment.platega_transaction_id:
            return False
        service: PlategaService | None = getattr(self, 'platega_service', None)
        if service is None:
            return False
        remote = await service.get_transaction(exact_id)
        if remote is None:
            return False
        # Temporarily bind only in-memory for full validation; commit occurs
        # after every persisted field matches the lost request.
        payment.platega_transaction_id = exact_id
        try:
            status = validate_status_payload(
                payment,
                remote,
                expected_merchant_id=service.merchant_id or '',
                expected_method_identifier=settings.get_platega_method_identifier(payment.payment_method_code),
            )
        except Exception:
            await db.rollback()
            raise
        payment.create_state = 'RECONCILED'
        payment.create_completed_at = datetime.now(UTC)
        payment.manual_reconcile_reason = None
        await db.commit()
        record = await record_observation(
            db,
            payment=payment,
            payload=remote,
            source='status',
            raw_body_sha256=canonical_json_sha256(remote),
            status=status,
        )
        processed = await self._apply_platega_transition(db, payment.id, status, remote)
        if processed:
            await mark_recorded_transition_processed(db, record.transition_id)
        return processed

    async def _apply_platega_transition(
        self,
        db: AsyncSession,
        payment_id: int,
        status: str,
        payload: dict[str, Any],
    ) -> bool:
        async with serialize_platega_payment(db, payment_id):
            return await self._apply_platega_transition_serialized(
                db,
                payment_id,
                status,
                payload,
            )

    async def _apply_platega_transition_serialized(
        self,
        db: AsyncSession,
        payment_id: int,
        status: str,
        payload: dict[str, Any],
    ) -> bool:
        platega_crud = import_module('app.database.crud.platega')
        payment = await platega_crud.get_platega_payment_by_id_for_update(db, payment_id)
        if payment is None:
            return False
        if not transition_allowed(payment.status, status):
            await db.rollback()
            logger.info(
                'Ignored stale Platega transition',
                payment_id=payment_id,
                current_status=payment.status,
                observed_status=status,
            )
            return True

        payment.provider_validated_at = datetime.now(UTC)
        payment.integrity_revision = int(payment.integrity_revision or 0) + 1
        payment.callback_payload = None
        metadata = dict(payment.metadata_json or {})
        metadata['last_provider_observation'] = {
            'hash': canonical_json_sha256(payload),
            'status': status,
        }
        payment.metadata_json = metadata
        payment.updated_at = datetime.now(UTC)

        if status == 'CONFIRMED':
            payment.status = status
            await db.flush()
            result = await self._finalize_platega_payment(db, payment, payload)
            if result is None:
                await db.rollback()
                return False
            await self._ensure_confirmation_effects(db, result)
            return True
        if status == 'CHARGEBACKED':
            return await self._reverse_platega_payment(db, payment, payload)

        payment.status = status
        if status == 'CANCELED':
            payment.is_paid = False
            payment.terminal_at = datetime.now(UTC)
        await db.commit()
        return True

    @staticmethod
    def _subscription_snapshot(subscription: Subscription | None) -> dict[str, Any] | None:
        if subscription is None:
            return None
        return {
            'id': subscription.id,
            'user_id': subscription.user_id,
            'status': subscription.status,
            'is_trial': bool(subscription.is_trial),
            'start_date': subscription.start_date.isoformat() if subscription.start_date else None,
            'end_date': subscription.end_date.isoformat() if subscription.end_date else None,
            'tariff_id': subscription.tariff_id,
            'traffic_limit_gb': subscription.traffic_limit_gb,
            'device_limit': subscription.device_limit,
            'connected_squads': list(subscription.connected_squads or []),
        }

    async def _effect(
        self,
        db: AsyncSession,
        payment_id: int,
        effect_key: str,
        *,
        effect_type: str,
        **values: Any,
    ) -> PlategaPaymentEffect:
        effect = await db.scalar(
            select(PlategaPaymentEffect)
            .where(
                PlategaPaymentEffect.payment_id == payment_id,
                PlategaPaymentEffect.effect_key == effect_key,
            )
            .with_for_update()
        )
        if effect is None:
            effect = PlategaPaymentEffect(
                payment_id=payment_id,
                effect_key=effect_key,
                effect_type=effect_type,
                **values,
            )
            db.add(effect)
            await db.flush()
        return effect

    async def _ensure_confirmation_effects(self, db: AsyncSession, payment: Any) -> None:
        """Reconstruct the exact effect journal after any mid-finalize restart."""

        metadata = dict(payment.metadata_json or {})
        purchase_token = metadata.get('purchase_token') if metadata.get('purpose') == 'guest_purchase' else None
        now = datetime.now(UTC)
        payment.is_paid = True
        payment.paid_at = payment.paid_at or now
        payment.status = 'CONFIRMED'

        if purchase_token:
            purchase = await db.scalar(select(GuestPurchase).where(GuestPurchase.token == purchase_token))
            subscription = None
            target_transaction = None
            if purchase is not None:
                if purchase.user_id:
                    subscription = await db.scalar(
                        select(Subscription)
                        .where(Subscription.user_id == purchase.user_id)
                        .order_by(Subscription.created_at.desc(), Subscription.id.desc())
                        .limit(1)
                    )
                target_transaction = await db.scalar(
                    select(Transaction).where(
                        Transaction.external_id == payment.correlation_id,
                        Transaction.payment_method == PaymentMethod.PLATEGA.value,
                    )
                )
            effect = await self._effect(
                db,
                payment.id,
                'entitlement',
                effect_type='ENTITLEMENT',
                target_user_id=purchase.user_id if purchase else None,
                target_subscription_id=subscription.id if subscription else None,
                target_transaction_id=target_transaction.id if target_transaction else None,
                amount_kopeks=payment.amount_kopeks,
            )
            if effect.before_json is None:
                effect.before_json = {'purchase_token': purchase_token, 'subscription': None}
            effect.after_json = {
                'purchase_id': purchase.id if purchase else None,
                'purchase_status': purchase.status if purchase else 'missing',
                'subscription': self._subscription_snapshot(subscription),
            }
            effect.state = 'APPLIED' if purchase is not None else 'MANUAL'
            effect.applied_at = now
            if purchase is None:
                effect.last_error = 'guest purchase missing after confirmation'
                payment.manual_reconcile_reason = effect.last_error
        elif payment.transaction_id:
            change = metadata.get('balance_change') or {}
            effect = await self._effect(
                db,
                payment.id,
                'balance',
                effect_type='BALANCE',
                target_user_id=payment.user_id,
                target_transaction_id=payment.transaction_id,
                amount_kopeks=payment.amount_kopeks,
            )
            effect.before_json = {'balance_kopeks': change.get('old_balance')}
            effect.after_json = {'balance_kopeks': change.get('new_balance')}
            effect.state = 'APPLIED'
            effect.applied_at = effect.applied_at or now

        if not purchase_token:
            entitlement_effect = await db.scalar(
                select(PlategaPaymentEffect).where(
                    PlategaPaymentEffect.payment_id == payment.id,
                    PlategaPaymentEffect.effect_key == 'entitlement',
                    PlategaPaymentEffect.state.in_(['PLANNED', 'PROCESSING']),
                )
            )
            if entitlement_effect is not None:
                subscription = None
                if entitlement_effect.target_subscription_id:
                    subscription = await db.get(
                        Subscription,
                        entitlement_effect.target_subscription_id,
                    )
                if subscription is None and payment.user_id:
                    subscription = await db.scalar(
                        select(Subscription)
                        .where(Subscription.user_id == payment.user_id)
                        .order_by(Subscription.created_at.desc(), Subscription.id.desc())
                        .limit(1)
                    )
                entitlement_effect.target_subscription_id = subscription.id if subscription else None
                entitlement_effect.after_json = {'subscription': self._subscription_snapshot(subscription)}
                entitlement_effect.state = 'APPLIED'
                entitlement_effect.applied_at = now

        referral_effect = await db.scalar(
            select(PlategaPaymentEffect).where(
                PlategaPaymentEffect.payment_id == payment.id,
                PlategaPaymentEffect.effect_key == 'referral',
            )
        )
        if referral_effect is not None and referral_effect.state != 'APPLIED':
            before = referral_effect.before_json or {}
            max_earning_id = int(before.get('max_earning_id') or 0)
            earnings = list(
                (
                    await db.scalars(
                        select(ReferralEarning).where(
                            ReferralEarning.id > max_earning_id,
                            ReferralEarning.referral_id == payment.user_id,
                            ReferralEarning.reason.in_(['referral_first_topup', 'referral_commission_topup']),
                        )
                    )
                ).all()
            )
            before_balances = {int(key): int(value) for key, value in (before.get('balances') or {}).items()}
            current_users = []
            if before_balances:
                current_users = list((await db.scalars(select(User).where(User.id.in_(before_balances)))).all())
            rewards = []
            for reward_user in current_users:
                delta = reward_user.balance_kopeks - before_balances[reward_user.id]
                if delta > 0:
                    rewards.append({'user_id': reward_user.id, 'amount_kopeks': delta})
            referral_effect.after_json = {
                'rewards': rewards,
                'earnings': [
                    {
                        'id': earning.id,
                        'user_id': earning.user_id,
                        'amount_kopeks': earning.amount_kopeks,
                    }
                    for earning in earnings
                ],
            }
            referral_effect.amount_kopeks = sum(item['amount_kopeks'] for item in rewards)
            referral_effect.state = 'APPLIED'
            referral_effect.applied_at = now

        await db.commit()

    async def _reverse_platega_payment(
        self,
        db: AsyncSession,
        payment: Any,
        payload: dict[str, Any],
    ) -> bool:
        """Exactly-once bounded compensation for a terminal chargeback."""

        if payment.status == 'CHARGEBACKED':
            await db.rollback()
            return True

        now = datetime.now(UTC)
        manual_reasons: list[str] = []
        debt = 0
        effects = list(
            (
                await db.scalars(
                    select(PlategaPaymentEffect).where(PlategaPaymentEffect.payment_id == payment.id).with_for_update()
                )
            ).all()
        )

        entitlement = next((item for item in effects if item.effect_type == 'ENTITLEMENT'), None)
        if entitlement is not None and entitlement.state not in {'REVERSED', 'PARTIAL_MANUAL'}:
            after = (entitlement.after_json or {}).get('subscription')
            before = (entitlement.before_json or {}).get('subscription')
            purchase_token = (entitlement.before_json or {}).get('purchase_token')
            purchase = None
            if purchase_token:
                purchase = await db.scalar(
                    select(GuestPurchase).where(GuestPurchase.token == purchase_token).with_for_update()
                )
                # Guest fulfillment has its own durable retry loop. It may have
                # completed after the confirmation transition was journaled.
                if after is None and purchase is not None and purchase.user_id:
                    late_subscription = await db.scalar(
                        select(Subscription)
                        .where(Subscription.user_id == purchase.user_id)
                        .order_by(Subscription.created_at.desc(), Subscription.id.desc())
                        .with_for_update()
                        .limit(1)
                    )
                    if late_subscription is not None and purchase.status == GuestPurchaseStatus.DELIVERED.value:
                        after = self._subscription_snapshot(late_subscription)
                        entitlement.after_json = {
                            **(entitlement.after_json or {}),
                            'subscription': after,
                            'late_fulfillment_reconciled': True,
                        }
                        entitlement.target_subscription_id = late_subscription.id
            subscription = None
            if entitlement.target_subscription_id:
                subscription = await db.scalar(
                    select(Subscription).where(Subscription.id == entitlement.target_subscription_id).with_for_update()
                )
            if after and subscription and self._subscription_snapshot(subscription) == after:
                if before:
                    subscription.status = before['status']
                    subscription.is_trial = before['is_trial']
                    subscription.start_date = datetime.fromisoformat(before['start_date'])
                    subscription.end_date = datetime.fromisoformat(before['end_date'])
                    subscription.tariff_id = before['tariff_id']
                    subscription.traffic_limit_gb = before['traffic_limit_gb']
                    subscription.device_limit = before['device_limit']
                    subscription.connected_squads = before['connected_squads']
                else:
                    subscription.status = SubscriptionStatus.DISABLED.value
                    subscription.end_date = min(subscription.end_date, now)
                from app.services.remnawave_retry_queue import remnawave_retry_queue

                await remnawave_retry_queue.enqueue(
                    subscription.id,
                    subscription.user_id,
                    action='update',
                    operation='platega_chargeback',
                    db=db,
                    commit=False,
                )
                entitlement.state = 'REVERSED'
                entitlement.reversed_at = now
            elif after is None:
                entitlement.state = 'REVERSED'
                entitlement.reversed_at = now
            else:
                entitlement.state = 'PARTIAL_MANUAL'
                entitlement.last_error = 'subscription changed after payment; automatic restore is unsafe'
                manual_reasons.append(entitlement.last_error)

            if purchase_token:
                if purchase is not None:
                    purchase.status = GuestPurchaseStatus.CHARGEBACKED.value

        referral = next((item for item in effects if item.effect_type == 'REFERRAL'), None)
        if referral is not None and referral.state not in {'REVERSED', 'PARTIAL_MANUAL'}:
            referral_debt = 0
            reward_rows = (referral.after_json or {}).get('rewards')
            if reward_rows is None:
                reward_rows = (referral.after_json or {}).get('earnings', [])
            for index, reward in enumerate(reward_rows):
                reward_user = await db.scalar(select(User).where(User.id == int(reward['user_id'])).with_for_update())
                amount = max(0, int(reward['amount_kopeks']))
                if reward_user is None:
                    referral_debt += amount
                    continue
                reversible = min(max(0, reward_user.balance_kopeks), amount)
                reward_user.balance_kopeks -= reversible
                referral_debt += amount - reversible
                reward_external_id = f'chargeback-referral:{payment.platega_transaction_id}:{index}'
                reward_refund = await db.scalar(
                    select(Transaction).where(
                        Transaction.external_id == reward_external_id,
                        Transaction.payment_method == PaymentMethod.PLATEGA.value,
                    )
                )
                if reward_refund is None:
                    reward_refund = Transaction(
                        user_id=reward_user.id,
                        type=TransactionType.REFUND.value,
                        amount_kopeks=-reversible,
                        description='Platega referral chargeback compensation',
                        payment_method=PaymentMethod.PLATEGA.value,
                        external_id=reward_external_id,
                        is_completed=reversible == amount,
                        completed_at=now if reversible == amount else None,
                    )
                    db.add(reward_refund)
                    await db.flush()
                    db.add(
                        ReferralEarning(
                            user_id=reward_user.id,
                            referral_id=payment.user_id,
                            amount_kopeks=-reversible,
                            reason='platega_chargeback_reversal',
                            referral_transaction_id=reward_refund.id,
                        )
                    )
            referral.reversal_debt_kopeks = referral_debt
            referral.reversed_at = now
            referral.state = 'REVERSED' if referral_debt == 0 else 'PARTIAL_MANUAL'
            if referral_debt:
                referral.last_error = 'referral balance is insufficient for full reversal'
                manual_reasons.append(referral.last_error)
                debt += referral_debt

        balance = next((item for item in effects if item.effect_type == 'BALANCE'), None)
        if balance is not None and balance.state not in {'REVERSED', 'PARTIAL_MANUAL'}:
            user = await db.scalar(select(User).where(User.id == balance.target_user_id).with_for_update())
            amount = max(0, balance.amount_kopeks)
            reversible = min(max(0, user.balance_kopeks), amount) if user else 0
            if user:
                user.balance_kopeks -= reversible
            balance_debt = amount - reversible
            balance.reversal_debt_kopeks = balance_debt
            balance.reversed_at = now
            balance.state = 'REVERSED' if balance_debt == 0 else 'PARTIAL_MANUAL'
            if balance_debt:
                balance.last_error = 'customer balance is insufficient for full reversal'
                manual_reasons.append(balance.last_error)
                debt += balance_debt

        transaction_ids = {effect.target_transaction_id for effect in effects if effect.target_transaction_id}
        if transaction_ids:
            transactions = list(
                (
                    await db.scalars(select(Transaction).where(Transaction.id.in_(transaction_ids)).with_for_update())
                ).all()
            )
            for transaction in transactions:
                transaction.is_completed = False

        refund_external_id = f'chargeback:{payment.platega_transaction_id}'
        refund = await db.scalar(
            select(Transaction).where(
                Transaction.external_id == refund_external_id,
                Transaction.payment_method == PaymentMethod.PLATEGA.value,
            )
        )
        if refund is None and payment.user_id:
            refund = Transaction(
                user_id=payment.user_id,
                type=TransactionType.REFUND.value,
                amount_kopeks=-payment.amount_kopeks,
                description='Platega chargeback compensation',
                payment_method=PaymentMethod.PLATEGA.value,
                external_id=refund_external_id,
                is_completed=not manual_reasons,
                completed_at=now if not manual_reasons else None,
            )
            db.add(refund)

        payment.status = 'CHARGEBACKED'
        payment.is_paid = False
        payment.terminal_at = now
        payment.reversal_debt_kopeks = debt
        payment.manual_reconcile_reason = '; '.join(dict.fromkeys(manual_reasons)) or None
        metadata = dict(payment.metadata_json or {})
        metadata['chargeback_observation'] = {
            'hash': canonical_json_sha256(payload),
            'processed_at': now.isoformat(),
        }
        payment.metadata_json = metadata
        await db.commit()
        return True

    async def _finalize_platega_payment(
        self,
        db: AsyncSession,
        payment: Any,
        payload: dict[str, Any] | None,
    ) -> Any:
        payment_module = import_module('app.services.payment_service')

        paid_at = None
        if isinstance(payload, dict):
            paid_at_raw = payload.get('paidAt') or payload.get('confirmedAt')
            if paid_at_raw:
                try:
                    paid_at_parsed = datetime.fromisoformat(str(paid_at_raw))
                    paid_at = paid_at_parsed if paid_at_parsed.tzinfo else paid_at_parsed.replace(tzinfo=UTC)
                except ValueError:
                    paid_at = None

        # FOR UPDATE lock already acquired by caller — just check idempotency
        if payment.transaction_id:
            logger.info(
                'Platega платеж уже связан с транзакцией',
                correlation_id=payment.correlation_id,
                transaction_id=payment.transaction_id,
            )
            return payment

        # Read fresh metadata AFTER lock to avoid stale data
        metadata = dict(getattr(payment, 'metadata_json', {}) or {})

        # --- Guest purchase flow (landing page) ---
        from app.services.payment.common import try_fulfill_guest_purchase

        purchase_token = metadata.get('purchase_token') if metadata.get('purpose') == 'guest_purchase' else None
        if purchase_token:
            purchase_before = await db.scalar(select(GuestPurchase).where(GuestPurchase.token == purchase_token))
            subscription_before = None
            if purchase_before is not None and purchase_before.user_id:
                subscription_before = await db.scalar(
                    select(Subscription)
                    .where(Subscription.user_id == purchase_before.user_id)
                    .order_by(Subscription.created_at.desc(), Subscription.id.desc())
                    .limit(1)
                )
            entitlement_effect = await self._effect(
                db,
                payment.id,
                'entitlement',
                effect_type='ENTITLEMENT',
                amount_kopeks=payment.amount_kopeks,
                before_json={
                    'purchase_token': purchase_token,
                    'purchase_status': purchase_before.status if purchase_before else 'missing',
                    'subscription': self._subscription_snapshot(subscription_before),
                },
            )
            entitlement_effect.state = 'PLANNED'

        guest_result = await try_fulfill_guest_purchase(
            db,
            metadata=metadata,
            payment_amount_kopeks=payment.amount_kopeks,
            provider_payment_id=payment.correlation_id,
            provider_name='platega',
        )
        if guest_result is not None:
            payment.status = 'CONFIRMED'
            payment.is_paid = True
            payment.paid_at = paid_at or datetime.now(UTC)
            payment.updated_at = datetime.now(UTC)
            await db.commit()
            return payment

        if payload is not None:
            metadata['provider_confirmation'] = {
                'hash': canonical_json_sha256(payload),
                'status': 'CONFIRMED',
            }

        # Inline field assignments instead of update_platega_payment() which commits
        # and would release the FOR UPDATE lock prematurely
        payment.status = 'CONFIRMED'
        payment.is_paid = True
        if paid_at is not None:
            payment.paid_at = paid_at
        payment.metadata_json = metadata
        if payload is not None:
            payment.callback_payload = payload
        payment.updated_at = datetime.now(UTC)

        balance_already_credited = bool(metadata.get('balance_credited'))

        invoice_message = metadata.get('invoice_message') or {}
        if getattr(self, 'bot', None):
            chat_id = invoice_message.get('chat_id')
            message_id = invoice_message.get('message_id')
            if chat_id and message_id:
                try:
                    await self.bot.delete_message(chat_id, message_id)
                except Exception as delete_error:  # pragma: no cover - depends on bot rights
                    logger.warning('Не удалось удалить Platega счёт', message_id=message_id, delete_error=delete_error)
                else:
                    metadata.pop('invoice_message', None)

        user = await payment_module.get_user_by_id(db, payment.user_id)
        if not user:
            logger.error('Пользователь не найден для Platega', user_id=payment.user_id)
            return payment

        # Убеждаемся, что промогруппы загружены в асинхронном контексте,
        # чтобы избежать попыток ленивой загрузки без greenlet
        await db.refresh(user, attribute_names=['promo_group', 'user_promo_groups'])
        for user_promo_group in getattr(user, 'user_promo_groups', []):
            await db.refresh(user_promo_group, attribute_names=['promo_group'])

        promo_group = user.get_primary_promo_group()
        subscription = getattr(user, 'subscription', None)
        referrer_info = format_referrer_info(user)

        transaction_external_id = (
            str(payload.get('id'))
            if isinstance(payload, dict) and payload.get('id')
            else payment.platega_transaction_id
        )

        existing_transaction = None
        if transaction_external_id:
            existing_transaction = await payment_module.get_transaction_by_external_id(
                db,
                transaction_external_id,
                PaymentMethod.PLATEGA,
            )

        platega_name = settings.get_platega_display_name()
        method_display = settings.get_platega_method_display_name(payment.payment_method_code)
        description = (
            f'Пополнение через {platega_name} ({method_display})'
            if method_display
            else f'Пополнение через {platega_name}'
        )

        transaction = existing_transaction
        created_transaction = False

        if not transaction:
            transaction = await payment_module.create_transaction(
                db,
                user_id=payment.user_id,
                type=TransactionType.DEPOSIT,
                amount_kopeks=payment.amount_kopeks,
                description=description,
                payment_method=PaymentMethod.PLATEGA,
                external_id=transaction_external_id or payment.correlation_id,
                is_completed=True,
                created_at=getattr(payment, 'created_at', None),
                commit=False,
            )
            created_transaction = True

        await payment_module.link_platega_payment_to_transaction(db, payment=payment, transaction_id=transaction.id)

        should_credit_balance = created_transaction or not balance_already_credited

        if not should_credit_balance:
            logger.info('Platega платеж уже зачислил баланс ранее', correlation_id=payment.correlation_id)
            return payment

        # Lock user row to prevent concurrent balance race conditions
        from app.database.crud.user import lock_user_for_update

        user = await lock_user_for_update(db, user)

        old_balance = user.balance_kopeks
        was_first_topup = not user.has_made_first_topup

        user.balance_kopeks += payment.amount_kopeks
        user.updated_at = datetime.now(UTC)
        await db.commit()
        await db.refresh(user)

        # Emit deferred side-effects after atomic commit
        from app.database.crud.transaction import emit_transaction_side_effects

        await emit_transaction_side_effects(
            db,
            transaction,
            amount_kopeks=payment.amount_kopeks,
            user_id=payment.user_id,
            type=TransactionType.DEPOSIT,
            payment_method=PaymentMethod.PLATEGA,
            external_id=transaction_external_id or payment.correlation_id,
        )

        topup_status = '🆕 Первое пополнение' if was_first_topup else '🔄 Пополнение'

        try:
            from app.services.referral_service import process_referral_topup

            max_earning_id = await db.scalar(select(ReferralEarning.id).order_by(ReferralEarning.id.desc()).limit(1))
            referral_user_ids = [user.id]
            if user.referred_by_id:
                referral_user_ids.append(user.referred_by_id)
            referral_users = list((await db.scalars(select(User).where(User.id.in_(referral_user_ids)))).all())
            referral_effect = await self._effect(
                db,
                payment.id,
                'referral',
                effect_type='REFERRAL',
                target_user_id=payment.user_id,
                before_json={
                    'max_earning_id': int(max_earning_id or 0),
                    'balances': {str(item.id): item.balance_kopeks for item in referral_users},
                },
            )
            referral_effect.state = 'PROCESSING'
            await db.commit()

            await process_referral_topup(
                db,
                user.id,
                payment.amount_kopeks,
                getattr(self, 'bot', None),
            )
        except Exception as error:
            logger.error('Ошибка обработки реферального пополнения Platega', error=error)

        if was_first_topup and not user.has_made_first_topup and not user.referred_by_id:
            user.has_made_first_topup = True
            await db.commit()
            await db.refresh(user)

        if getattr(self, 'bot', None):
            try:
                from app.services.admin_notification_service import AdminNotificationService

                notification_service = AdminNotificationService(self.bot)
                await notification_service.send_balance_topup_notification(
                    user,
                    transaction,
                    old_balance,
                    topup_status=topup_status,
                    referrer_info=referrer_info,
                    subscription=subscription,
                    promo_group=promo_group,
                    db=db,
                )
            except Exception as error:
                logger.error('Ошибка отправки админ уведомления Platega', error=error)

        method_title = settings.get_platega_method_display_title(payment.payment_method_code)

        if getattr(self, 'bot', None) and user.telegram_id:
            try:
                keyboard = await self.build_topup_success_keyboard(user)
                await self.bot.send_message(
                    user.telegram_id,
                    (
                        '✅ <b>Пополнение успешно!</b>\n\n'
                        f'💰 Сумма: {settings.format_price(payment.amount_kopeks)}\n'
                        f'🦊 Способ: {method_title}\n'
                        f'🆔 Транзакция: {transaction.id}\n\n'
                        'Баланс пополнен автоматически!'
                    ),
                    parse_mode='HTML',
                    reply_markup=keyboard,
                )
            except Exception as error:
                logger.error('Ошибка отправки уведомления пользователю Platega', error=error)

        try:
            from app.services.payment.common import send_cart_notification_after_topup

            before_subscription = await db.scalar(
                select(Subscription)
                .where(Subscription.user_id == user.id)
                .order_by(Subscription.created_at.desc(), Subscription.id.desc())
                .limit(1)
            )
            entitlement_effect = await self._effect(
                db,
                payment.id,
                'entitlement',
                effect_type='ENTITLEMENT',
                target_user_id=user.id,
                target_subscription_id=before_subscription.id if before_subscription else None,
                amount_kopeks=payment.amount_kopeks,
                before_json={'subscription': self._subscription_snapshot(before_subscription)},
            )

            await send_cart_notification_after_topup(user, payment.amount_kopeks, db, getattr(self, 'bot', None))
            after_subscription = await db.scalar(
                select(Subscription)
                .where(Subscription.user_id == user.id)
                .order_by(Subscription.created_at.desc(), Subscription.id.desc())
                .limit(1)
            )
            entitlement_effect.target_subscription_id = after_subscription.id if after_subscription else None
            entitlement_effect.after_json = {'subscription': self._subscription_snapshot(after_subscription)}
            entitlement_effect.state = 'APPLIED'
            entitlement_effect.applied_at = datetime.now(UTC)
            await db.commit()
        except Exception as error:
            logger.error(
                'Ошибка при работе с сохраненной корзиной для пользователя',
                user_id=payment.user_id,
                error=error,
                exc_info=True,
            )

        metadata['balance_change'] = {
            'old_balance': old_balance,
            'new_balance': user.balance_kopeks,
            'credited_at': datetime.now(UTC).isoformat(),
        }
        metadata['balance_credited'] = True

        await payment_module.update_platega_payment(
            db,
            payment=payment,
            metadata=metadata,
        )

        logger.info(
            '✅ Обработан Platega платеж для пользователя',
            correlation_id=payment.correlation_id,
            user_id=payment.user_id,
        )

        return payment
