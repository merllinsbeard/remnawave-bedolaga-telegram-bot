"""Pure durable-lifecycle rules shared by inline delivery and retries."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Literal

from app.config import settings


LifecycleOperation = Literal['create', 'retry', 'renew', 'switch', 'expire', 'suspend', 'resume', 'reconcile']


class RemnaWaveLifecycleError(RuntimeError):
    """A desired lifecycle state cannot be delivered safely."""


class RemnaWaveIdentityDriftError(RemnaWaveLifecycleError):
    """The panel response would replace a persisted subscription identity."""


@dataclass(frozen=True)
class DesiredSquadState:
    active_internal_squads: list[str]
    external_squad_uuid: str | None


def _unique(values: list[str] | None) -> list[str]:
    return list(dict.fromkeys(value.strip() for value in (values or []) if isinstance(value, str) and value.strip()))


def resolve_desired_squad_state(subscription, tariff=None) -> DesiredSquadState:
    """Resolve and, on first use, persist one deterministic capacity shard.

    Once assigned, the shard wins over changing tariff eligibility. Reassignment
    therefore requires an explicit write to assigned_capacity_squad_uuid.
    """

    if not settings.is_durable_remnawave_lifecycle_enabled():
        return DesiredSquadState(
            active_internal_squads=_unique(getattr(subscription, 'connected_squads', None)),
            external_squad_uuid=getattr(tariff, 'external_squad_uuid', None) if tariff else None,
        )
    if settings.REMNAWAVE_EXTERNAL_SQUAD_POLICY != 'global_only':
        raise RemnaWaveLifecycleError('durable lifecycle requires global_only External Squad policy')

    assignment = getattr(subscription, 'assigned_capacity_squad_uuid', None)
    if not assignment:
        candidates = _unique(getattr(subscription, 'connected_squads', None))
        if not candidates and tariff is not None:
            candidates = _unique(getattr(tariff, 'allowed_squads', None))

        configured = settings.get_remnawave_capacity_squad_uuids()
        if configured:
            if candidates:
                configured_set = set(configured)
                candidates = [candidate for candidate in candidates if candidate in configured_set]
            else:
                candidates = configured

        if candidates:
            stable_id = int(getattr(subscription, 'id', 0) or 0)
            assignment = candidates[stable_id % len(candidates)]
            subscription.assigned_capacity_squad_uuid = assignment
        elif settings.REMNAWAVE_CAPACITY_ASSIGNMENT_MODE == 'single_required':
            raise RemnaWaveLifecycleError('no eligible Internal Squad is configured for capacity assignment')

    status = getattr(subscription, 'status', None)
    access_is_active = status is None or status in {'active', 'trial'}
    end_date = getattr(subscription, 'end_date', None)
    if access_is_active and end_date is not None:
        now = datetime.now(end_date.tzinfo or UTC)
        access_is_active = end_date > now

    return DesiredSquadState(
        active_internal_squads=[assignment] if assignment and access_is_active else [],
        external_squad_uuid=None,
    )


def ensure_identity_preserved(subscription, panel_user, *, expected_uuid: str | None = None) -> None:
    """Fail closed if update/retry would rotate stable RemnaWave identity."""

    stored_uuid = getattr(subscription, 'remnawave_uuid', None)
    required_uuid = expected_uuid or stored_uuid
    if required_uuid and getattr(panel_user, 'uuid', None) != required_uuid:
        raise RemnaWaveIdentityDriftError('RemnaWave UUID changed during lifecycle delivery')

    stored_short_uuid = getattr(subscription, 'remnawave_short_uuid', None)
    if stored_short_uuid and getattr(panel_user, 'short_uuid', None) != stored_short_uuid:
        raise RemnaWaveIdentityDriftError('RemnaWave shortUuid changed during lifecycle delivery')

    stored_url = getattr(subscription, 'subscription_url', None)
    if stored_url and getattr(panel_user, 'subscription_url', None) != stored_url:
        raise RemnaWaveIdentityDriftError('RemnaWave subscription URL changed during lifecycle delivery')
