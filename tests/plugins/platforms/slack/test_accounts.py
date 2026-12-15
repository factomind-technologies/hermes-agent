"""One gateway serving several Slack apps through ``slack_accounts.json`` (issue #10099).

Each account is its own Slack app (its own ``xapp-`` app token), so each needs its own Socket Mode
connection and its own ``slack-app-token`` lock; all of them feed the adapter's one ``AsyncApp``,
whose listeners route by the event's ``team_id``. Driven through ``connect()`` against a real
temp ``HERMES_HOME`` and the real scoped-lock directory, with only Slack's transport faked.
"""

import asyncio
import json
import os
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import gateway.status as gateway_status
import plugins.platforms.slack.adapter as _slack_mod
from gateway.config import PlatformConfig
from hermes_constants import get_hermes_home
from plugins.platforms.slack.accounts import LOCK_SCOPE, SlackAccountsError, parse_slack_accounts
from plugins.platforms.slack.adapter import SlackAdapter

PRIMARY_APP = "xapp-primary"
ACCOUNTS = [
    {"name": "partner", "bot_token": "xoxb-partner", "app_token": "xapp-partner"},
    {"name": "customer", "bot_token": "xoxb-customer", "app_token": "xapp-customer"},
]
TEAMS = {"xoxb-primary": "T_PRIMARY", "xoxb-partner": "T_PARTNER", "xoxb-customer": "T_CUSTOMER"}


class _FakeSocketHandler:
    """Stands in for ``AsyncSocketModeHandler``: parks until closed."""

    def __init__(self, app, app_token, proxy=None):
        self.app, self.app_token = app, app_token
        self.client = MagicMock(spec=[])  # no SDK task attrs / probes: healthy by default
        self.closed = asyncio.Event()

    async def start_async(self):
        await self.closed.wait()

    async def close_async(self):
        self.closed.set()


def _web_client(token, **_kwargs):
    client = MagicMock()
    client.token = token
    client.auth_test = AsyncMock(return_value={
        "user_id": f"U_{TEAMS[token]}", "user": "hermes", "team_id": TEAMS[token], "team": TEAMS[token]})
    return client


@pytest.fixture()
def write_accounts():
    def _write(entries):
        path = get_hermes_home() / "slack_accounts.json"
        path.write_text(json.dumps(entries), encoding="utf-8")
        os.chmod(path, 0o600)
    return _write


@pytest.fixture()
def handlers():
    return []


@pytest.fixture()
def slack_transport(handlers, monkeypatch):
    monkeypatch.setenv("SLACK_APP_TOKEN", PRIMARY_APP)

    def _handler(app, app_token, proxy=None):
        handler = _FakeSocketHandler(app, app_token, proxy)
        handlers.append(handler)
        return handler

    with (patch.object(_slack_mod, "SLACK_AVAILABLE", True),
          patch.object(_slack_mod, "AsyncApp", side_effect=lambda **kw: MagicMock(client=_web_client(kw["token"]))),
          patch.object(_slack_mod, "AsyncWebClient", side_effect=lambda token, **kw: _web_client(token)),
          patch.object(_slack_mod, "AsyncSocketModeHandler", side_effect=_handler),
          patch.object(SlackAdapter, "_register_bolt_handlers"),
          patch.object(SlackAdapter, "_ensure_socket_watchdog")):
        yield


def _adapter():
    return SlackAdapter(PlatformConfig(enabled=True, token="xoxb-primary"))


def _lock_held(app_token):
    return gateway_status._get_scope_lock_path(LOCK_SCOPE, app_token).exists()


@pytest.mark.asyncio
async def test_each_account_gets_its_own_socket_lock_and_workspace(slack_transport, handlers, write_accounts):
    write_accounts(ACCOUNTS)
    adapter = _adapter()

    assert await adapter.connect() is True

    assert [h.app_token for h in handlers] == [PRIMARY_APP, "xapp-partner", "xapp-customer"]
    assert len({id(h.app) for h in handlers}) == 1, "every socket must feed the one AsyncApp"
    assert set(adapter._team_clients) == {"T_PRIMARY", "T_PARTNER", "T_CUSTOMER"}
    assert adapter._get_client("C1", team_id="T_PARTNER").token == "xoxb-partner"
    assert all(_lock_held(t) for t in (PRIMARY_APP, "xapp-partner", "xapp-customer"))

    await adapter.disconnect()

    assert all(h.closed.is_set() for h in handlers)
    assert not any(_lock_held(t) for t in (PRIMARY_APP, "xapp-partner", "xapp-customer"))


@pytest.mark.asyncio
async def test_without_accounts_file_only_the_primary_socket_runs(slack_transport, handlers):
    adapter = _adapter()

    assert await adapter.connect() is True

    assert [h.app_token for h in handlers] == [PRIMARY_APP]
    assert not (get_hermes_home() / "slack_channel_teams.json").exists()
    await adapter.disconnect()


@pytest.mark.asyncio
async def test_account_token_held_elsewhere_fails_connect_and_keeps_no_lock(slack_transport, handlers, write_accounts):
    write_accounts(ACCOUNTS)
    real_acquire = gateway_status.acquire_scoped_lock

    def _acquire(scope, identity, metadata=None):
        if identity == "xapp-customer":
            return False, {"pid": 4242}
        return real_acquire(scope, identity, metadata=metadata)

    adapter = _adapter()
    with patch.object(gateway_status, "acquire_scoped_lock", side_effect=_acquire):
        assert await adapter.connect() is False

    assert adapter.has_fatal_error and adapter.fatal_error_retryable
    assert "'customer'" in adapter.fatal_error_message and "4242" in adapter.fatal_error_message
    assert handlers == []
    assert not any(_lock_held(t) for t in (PRIMARY_APP, "xapp-partner"))


@pytest.mark.asyncio
async def test_broken_accounts_file_is_a_permanent_error_that_never_echoes_tokens(slack_transport, handlers,
                                                                                write_accounts):
    write_accounts([{"name": "partner", "bot_token": "xoxb-partner", "app_token": PRIMARY_APP}])
    adapter = _adapter()

    assert await adapter.connect() is False

    assert adapter.has_fatal_error and not adapter.fatal_error_retryable
    assert "partner" in adapter.fatal_error_message
    assert PRIMARY_APP not in adapter.fatal_error_message and "xoxb-partner" not in adapter.fatal_error_message
    assert handlers == [] and not _lock_held(PRIMARY_APP)


@pytest.mark.asyncio
async def test_watchdog_restarts_a_dead_account_socket(slack_transport, handlers, write_accounts):
    write_accounts(ACCOUNTS[:1])
    adapter = _adapter()
    assert await adapter.connect() is True
    partner = handlers[1]

    partner.closed.set()  # the account's Socket Mode task ends on its own
    await asyncio.sleep(0)
    await adapter._heal_account_sockets()

    assert [h.app_token for h in handlers] == [PRIMARY_APP, "xapp-partner", "xapp-partner"]
    assert not handlers[2].closed.is_set()
    await adapter.disconnect()


@pytest.mark.asyncio
async def test_drain_closes_account_sockets(slack_transport, handlers, write_accounts):
    write_accounts(ACCOUNTS[:1])
    adapter = _adapter()
    assert await adapter.connect() is True

    await adapter.stop_inbound()

    assert all(h.closed.is_set() for h in handlers)
    await adapter.disconnect()


@pytest.mark.asyncio
async def test_channel_workspace_survives_a_restart(slack_transport, handlers, write_accounts):
    write_accounts(ACCOUNTS[:1])
    first = _adapter()
    assert await first.connect() is True
    first._remember_channel_team("C_SHARED_ID", "T_PARTNER")
    await first.disconnect()

    second = _adapter()
    assert await second.connect() is True

    assert second._get_client("C_SHARED_ID").token == "xoxb-partner"
    await second.disconnect()


def test_misspelled_key_is_named_with_a_suggestion_and_no_value():
    entry = {"name": "trading", "bot_token": "xoxb-trading", "app_topen": "xapp-trading"}

    with pytest.raises(SlackAccountsError) as caught:
        parse_slack_accounts([entry])

    assert "'app_topen'" in str(caught.value) and "did you mean 'app_token'" in str(caught.value)
    assert "xapp-trading" not in str(caught.value) and "xoxb-trading" not in str(caught.value)
