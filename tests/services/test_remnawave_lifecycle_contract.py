from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

import app.services.subscription_service as subscription_service_module
from app.config import Settings, settings
from app.services.remnawave_lifecycle import (
    DesiredSquadState,
    RemnaWaveIdentityDriftError,
    RemnaWaveLifecycleError,
    ensure_identity_preserved,
    resolve_desired_squad_state,
)
from app.services.subscription_service import SubscriptionService


@pytest.fixture
def durable_settings(monkeypatch):
    monkeypatch.setattr(settings, 'REMNAWAVE_LIFECYCLE_MODE', 'durable')
    monkeypatch.setattr(settings, 'REMNAWAVE_CAPACITY_ASSIGNMENT_MODE', 'single_required')
    monkeypatch.setattr(settings, 'REMNAWAVE_CAPACITY_SQUAD_UUIDS', 'squad-a,squad-b')
    monkeypatch.setattr(settings, 'REMNAWAVE_EXTERNAL_SQUAD_POLICY', 'global_only')


def test_capacity_assignment_is_persisted_and_tariff_changes_do_not_move_it(durable_settings):
    subscription = SimpleNamespace(
        id=3,
        connected_squads=[],
        assigned_capacity_squad_uuid=None,
    )
    tariff = SimpleNamespace(allowed_squads=['squad-a', 'squad-b'], external_squad_uuid='must-be-cleared')

    first = resolve_desired_squad_state(subscription, tariff)
    tariff.allowed_squads = ['squad-a']
    second = resolve_desired_squad_state(subscription, tariff)

    assert subscription.assigned_capacity_squad_uuid == 'squad-b'
    assert first.active_internal_squads == ['squad-b']
    assert second.active_internal_squads == ['squad-b']
    assert first.external_squad_uuid is None
    assert second.external_squad_uuid is None


def test_suspend_clears_access_and_resume_reuses_persisted_assignment(durable_settings):
    subscription = SimpleNamespace(
        id=3,
        status='active',
        connected_squads=['squad-a'],
        assigned_capacity_squad_uuid=None,
    )

    active = resolve_desired_squad_state(subscription)
    subscription.status = 'disabled'
    suspended = resolve_desired_squad_state(subscription)
    subscription.status = 'active'
    resumed = resolve_desired_squad_state(subscription)

    assert active.active_internal_squads == ['squad-a']
    assert suspended.active_internal_squads == []
    assert subscription.assigned_capacity_squad_uuid == 'squad-a'
    assert resumed.active_internal_squads == ['squad-a']


def test_capacity_assignment_never_bypasses_tariff_eligibility(durable_settings):
    subscription = SimpleNamespace(
        id=3,
        status='active',
        connected_squads=[],
        assigned_capacity_squad_uuid=None,
    )
    tariff = SimpleNamespace(allowed_squads=['not-configured'], external_squad_uuid=None)

    with pytest.raises(RemnaWaveLifecycleError):
        resolve_desired_squad_state(subscription, tariff)


def test_single_required_fails_closed_without_assignment(durable_settings, monkeypatch):
    monkeypatch.setattr(settings, 'REMNAWAVE_CAPACITY_SQUAD_UUIDS', '')
    subscription = SimpleNamespace(id=1, connected_squads=[], assigned_capacity_squad_uuid=None)

    with pytest.raises(RemnaWaveLifecycleError):
        resolve_desired_squad_state(subscription, SimpleNamespace(allowed_squads=[]))


def test_single_optional_represents_intentional_empty_access(durable_settings, monkeypatch):
    monkeypatch.setattr(settings, 'REMNAWAVE_CAPACITY_ASSIGNMENT_MODE', 'single_optional')
    monkeypatch.setattr(settings, 'REMNAWAVE_CAPACITY_SQUAD_UUIDS', '')
    subscription = SimpleNamespace(id=1, connected_squads=[], assigned_capacity_squad_uuid=None)

    desired = resolve_desired_squad_state(subscription, SimpleNamespace(allowed_squads=[]))

    assert desired.active_internal_squads == []
    assert desired.external_squad_uuid is None


def test_identity_guard_preserves_uuid_short_uuid_and_subscription_url():
    subscription = SimpleNamespace(
        remnawave_uuid='uuid-stable',
        remnawave_short_uuid='short-stable',
        subscription_url='https://sub.local/stable',
    )
    panel_user = SimpleNamespace(
        uuid='uuid-stable',
        short_uuid='short-stable',
        subscription_url='https://sub.local/stable',
    )

    ensure_identity_preserved(subscription, panel_user)

    for field, drifted_value in (
        ('uuid', 'uuid-new'),
        ('short_uuid', 'short-new'),
        ('subscription_url', 'https://sub.local/new'),
    ):
        drifted = SimpleNamespace(**vars(panel_user))
        setattr(drifted, field, drifted_value)
        with pytest.raises(RemnaWaveIdentityDriftError):
            ensure_identity_preserved(subscription, drifted)


def test_durable_config_rejects_automatic_device_or_switch_traffic_resets():
    base = {
        'BOT_TOKEN': 'test-token',
        'REMNAWAVE_LIFECYCLE_MODE': 'durable',
        'REMNAWAVE_CAPACITY_ASSIGNMENT_MODE': 'single_required',
        'REMNAWAVE_CAPACITY_SQUAD_UUIDS': 'squad-a',
        'REMNAWAVE_EXTERNAL_SQUAD_POLICY': 'global_only',
        'RESET_TRAFFIC_ON_TARIFF_SWITCH': False,
    }
    configured = Settings(**base)
    assert configured.is_durable_remnawave_lifecycle_enabled()

    with pytest.raises(ValueError, match='HWID'):
        Settings(**base, RESET_DEVICES_ON_TARIFF_SWITCH=True)
    with pytest.raises(ValueError, match='RESET_TRAFFIC_ON_TARIFF_SWITCH'):
        Settings(**(base | {'RESET_TRAFFIC_ON_TARIFF_SWITCH': True}))
    with pytest.raises(ValueError, match='global_only'):
        Settings(**(base | {'REMNAWAVE_EXTERNAL_SQUAD_POLICY': 'tariff'}))
    with pytest.raises(ValueError, match='REMNAWAVE_CAPACITY_SQUAD_UUIDS'):
        Settings(**(base | {'REMNAWAVE_CAPACITY_SQUAD_UUIDS': ''}))


async def test_existing_user_update_preserves_devices_traffic_and_identity(durable_settings):
    panel_user = SimpleNamespace(
        uuid='uuid-stable',
        short_uuid='short-stable',
        subscription_url='https://sub.local/stable',
        happ_crypto_link='happ://stable',
    )

    class RecordingAPI:
        def __init__(self):
            self.update_kwargs = None

        async def get_user_by_uuid(self, uuid):
            assert uuid == panel_user.uuid
            return panel_user

        async def update_user(self, **kwargs):
            self.update_kwargs = kwargs
            return panel_user

        async def reset_user_devices(self, uuid):
            raise AssertionError('durable lifecycle must preserve HWIDs')

        async def reset_user_traffic(self, uuid):
            raise AssertionError('retry/renew/switch must preserve traffic unless explicitly requested')

    user = SimpleNamespace(
        id=7,
        full_name='Stable User',
        username='stable',
        telegram_id=700,
        email='stable@example.test',
    )
    subscription = SimpleNamespace(
        id=11,
        remnawave_uuid=panel_user.uuid,
        remnawave_short_uuid=panel_user.short_uuid,
        subscription_url=panel_user.subscription_url,
        status='active',
        end_date=datetime.now(UTC) + timedelta(days=30),
        traffic_limit_gb=100,
        tariff=None,
        connected_squads=[],
    )
    api = RecordingAPI()

    result = await SubscriptionService()._create_or_update_remnawave_user_multi(
        api,
        user,
        subscription,
        user_tag=None,
        hwid_limit=3,
        squad_state=DesiredSquadState([], None),
        reset_traffic=False,
        reset_reason=None,
    )

    assert result is panel_user
    assert api.update_kwargs['uuid'] == panel_user.uuid
    assert api.update_kwargs['active_internal_squads'] == []
    assert api.update_kwargs['external_squad_uuid'] is None
    assert 'used_traffic_bytes' not in api.update_kwargs


async def test_lifecycle_dispatch_recomputes_create_or_update_from_current_identity(monkeypatch):
    current_user = SimpleNamespace(remnawave_uuid=None)

    async def get_current_user(db, user_id):
        assert user_id == 7
        return current_user

    monkeypatch.setattr(subscription_service_module, 'get_user_by_id', get_current_user)
    monkeypatch.setattr(settings, 'MULTI_TARIFF_ENABLED', False)

    class RecordingService(SubscriptionService):
        def __init__(self):
            self.calls = []

        async def create_remnawave_user(self, db, subscription, **kwargs):
            self.calls.append(('create', kwargs['operation'], kwargs['lifecycle_revision']))
            return SimpleNamespace(uuid='created')

        async def update_remnawave_user(self, db, subscription, **kwargs):
            self.calls.append(('update', kwargs['operation'], kwargs['lifecycle_revision']))
            return SimpleNamespace(uuid='updated')

    service = RecordingService()
    subscription = SimpleNamespace(user_id=7, remnawave_uuid=None)

    await service.deliver_remnawave_lifecycle(
        object(),
        subscription,
        operation='retry',
        lifecycle_revision=4,
    )
    current_user.remnawave_uuid = 'uuid-now-present'
    await service.deliver_remnawave_lifecycle(
        object(),
        subscription,
        operation='retry',
        lifecycle_revision=5,
    )

    assert service.calls == [('create', 'retry', 4), ('update', 'retry', 5)]
