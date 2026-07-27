from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.external.remnawave_api import RemnaWaveAPI, RemnaWaveAPIError, UserStatus


def _api() -> RemnaWaveAPI:
    api = RemnaWaveAPI('http://panel.local', 'key')
    api._parse_user = lambda data: SimpleNamespace(
        uuid=data.get('uuid', 'panel-user'),
        short_uuid='short-stable',
        subscription_url='https://sub.local/stable',
        happ_crypto_link=None,
        hwid_device_limit=3,
    )
    api.enrich_user_with_happ_link = AsyncMock(side_effect=lambda user: user)
    return api


async def test_create_sends_intentional_empty_internal_and_explicit_null_external():
    api = _api()
    api._make_request = AsyncMock(return_value={'response': {'uuid': 'panel-user'}})

    await api.create_user(
        username='stable-user',
        expire_at=datetime.now(UTC) + timedelta(days=30),
        active_internal_squads=[],
        external_squad_uuid=None,
    )

    payload = api._make_request.call_args.args[2]
    assert payload['activeInternalSquads'] == []
    assert payload['externalSquadUuid'] is None


async def test_update_sends_intentional_empty_internal_and_explicit_null_external():
    api = _api()
    api._make_request = AsyncMock(return_value={'response': {'uuid': 'panel-user'}})

    await api.update_user(
        uuid='panel-user',
        status=UserStatus.DISABLED,
        active_internal_squads=[],
        external_squad_uuid=None,
    )

    payload = api._make_request.call_args.args[2]
    assert payload['activeInternalSquads'] == []
    assert payload['externalSquadUuid'] is None


@pytest.mark.parametrize('method', ['create', 'update'])
async def test_a039_fails_closed_without_dropping_requested_state(method: str):
    api = _api()
    api._make_request = AsyncMock(
        side_effect=RemnaWaveAPIError(
            'foreign key violation',
            400,
            {'errorCode': 'A039'},
        )
    )

    with pytest.raises(RemnaWaveAPIError):
        if method == 'create':
            await api.create_user(
                username='stable-user',
                expire_at=datetime.now(UTC) + timedelta(days=30),
                active_internal_squads=['internal-1'],
                external_squad_uuid=None,
            )
        else:
            await api.update_user(
                uuid='panel-user',
                active_internal_squads=['internal-1'],
                external_squad_uuid=None,
            )

    assert api._make_request.await_count == 1
    payload = api._make_request.call_args.args[2]
    assert payload['activeInternalSquads'] == ['internal-1']
    assert 'externalSquadUuid' in payload
    assert payload['externalSquadUuid'] is None
