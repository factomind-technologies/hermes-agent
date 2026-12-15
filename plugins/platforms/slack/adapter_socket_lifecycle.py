"""Socket Mode lifecycle pieces of ``SlackAdapter``: watchdog cancel, the drain-time inbound stop,
and the extra accounts of ``slack_accounts.json`` (see ``plugins.platforms.slack.accounts``)."""

import asyncio
import logging
from typing import Optional

from plugins.platforms.slack.accounts import (
    CHANNEL_TEAMS_FILE, NO_ACCOUNT_SOCKETS, ChannelTeamStore, SlackAccount, SlackAccountSockets,
    SlackAccountsError, acquire_account_locks, load_slack_accounts, release_account_locks)

logger = logging.getLogger("plugins.platforms.slack.adapter")


class SlackSocketLifecycleMixin:
    # Class defaults: no extra accounts until connect() claims some (test doubles skip __init__).
    _account_sockets: SlackAccountSockets = NO_ACCOUNT_SOCKETS
    _channel_team_store: Optional[ChannelTeamStore] = None

    async def _cancel_socket_watchdog(self, failure_msg: str) -> None:
        """Cancel and await the watchdog task (if any); exceptions are debug-logged."""
        watchdog_task = self._socket_watchdog_task
        self._socket_watchdog_task = None
        if watchdog_task is None or watchdog_task.done():
            return
        watchdog_task.cancel()
        try:
            await watchdog_task
        except asyncio.CancelledError:
            pass
        except Exception:  # pragma: no cover - defensive logging
            logger.debug(failure_msg, exc_info=True)

    async def stop_inbound(self) -> None:
        """Gateway drain: close Socket Mode while the message handler is still installed (#143122).

        Bolt acks an envelope before the listener runs, so one received after the handler
        withdrawal is dropped and never redelivered. ``_running=False`` first keeps the watchdog and
        the task-done callback from reconnecting; the reconnect lock waits out a restart already past
        its ``_running`` check, so its replacement socket is the one closed here. Web API clients
        (egress) stay open.
        """
        self._running = False
        await self._cancel_socket_watchdog("[Slack] Watchdog task raised during stop_inbound")
        async with self._socket_reconnect_lock:
            await self._stop_socket_mode_handler()
            await self._account_sockets.stop()

    # --- extra accounts (slack_accounts.json) ---------------------------------------------------

    def _load_slack_accounts(self, primary_app_token: str) -> Optional[tuple[SlackAccount, ...]]:
        """The configured extra accounts; ``None`` (fatal, not retryable) when the file is broken."""
        from hermes_constants import get_hermes_home
        try:
            return load_slack_accounts(get_hermes_home(), primary_app_token=primary_app_token)
        except SlackAccountsError as exc:
            logger.error("[Slack] %s — fix it and restart the gateway.", exc)
            self._set_fatal_error("slack_accounts_invalid", str(exc), retryable=False)
            return None

    def _claim_slack_accounts(self, accounts: tuple[SlackAccount, ...]) -> bool:
        """Lock every account's app token (all or nothing) and arm its socket and the persisted
        channel → workspace map. False, with the fatal error set, when another gateway holds one."""
        if not accounts:
            self._account_sockets, self._channel_team_store = NO_ACCOUNT_SOCKETS, None
            return True
        held, failure = acquire_account_locks(accounts)
        if failure:
            logger.error("[Slack] %s", failure)
            self._set_fatal_error("slack-app-token_lock", failure, retryable=True)
            return False
        self._account_sockets = SlackAccountSockets(accounts, new_handler=self._new_socket_handler)
        self._account_sockets.lock_identities = held
        from hermes_constants import get_hermes_home
        store = ChannelTeamStore(get_hermes_home() / CHANNEL_TEAMS_FILE, self._CHANNEL_TEAM_MAX)
        self._channel_team_store = None  # replaying saved claims must not rewrite the file
        for channel_id, team_id in store.claims():
            self._remember_channel_team(channel_id, team_id)
        self._channel_team_store = store
        logger.info("[Slack] %d extra Slack app account(s): %s", len(accounts),
                    ", ".join(a.name for a in accounts))
        return True

    def _release_account_locks(self) -> None:
        sockets = self._account_sockets
        held, sockets.lock_identities = sockets.lock_identities, ()
        release_account_locks(held)

    async def _close_slack_accounts(self) -> None:
        """Stop the account sockets and release their app-token locks (disconnect, reconnect)."""
        await self._account_sockets.stop()
        self._release_account_locks()
        self._account_sockets, self._channel_team_store = NO_ACCOUNT_SOCKETS, None

    async def _heal_account_sockets(self) -> None:
        """Watchdog tick for the account sockets, under the reconnect lock ``stop_inbound`` takes."""
        if self._account_sockets is NO_ACCOUNT_SOCKETS:
            return
        async with self._socket_reconnect_lock:
            if self._running:
                await self._account_sockets.heal(
                    first_ping_grace_s=self._socket_first_ping_grace_s,
                    stale_factor=self._socket_ping_stale_factor)
