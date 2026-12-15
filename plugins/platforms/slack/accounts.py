"""Extra Slack apps served by one gateway: ``<HERMES_HOME>/slack_accounts.json`` (issue #10099).

The primary app stays ``SLACK_BOT_TOKEN`` + ``SLACK_APP_TOKEN``. Each account in the file is
another Slack app, usually installed in another workspace, with its own tokens::

    [{"name": "partner", "bot_token": "xoxb-...", "app_token": "xapp-..."}]

An account adds one Socket Mode connection that feeds the adapter's single ``AsyncApp``: every
listener resolves its Web API client from the event's ``team_id``, never from the app that
delivered it, so one listener set (plugin handlers included) serves every workspace. The
account's bot token joins the workspace clients; its app token gets its own ``slack-app-token``
scoped lock, because two processes on one app token make Slack split events between them; and
the channel → workspace map persists in ``slack_channel_teams.json`` so a send after a restart
still picks the right workspace's token.

- ``SlackAccount`` / ``load_slack_accounts``: the parsed file (errors never quote a token).
- ``acquire_account_locks`` / ``release_account_locks``: all-or-nothing app-token locks.
- ``SlackAccountSockets``: the extra Socket Mode handlers, their teardown and watchdog healing.
- ``_cancel_socket_tasks``, ``socket_transport_connected``, ``socket_ping_pong_stale``: Socket
  Mode teardown and health probes shared with the adapter's primary socket.
- ``ChannelTeamStore``: the persisted channel → workspace claims.
"""

from __future__ import annotations

import asyncio
import difflib
import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence

logger = logging.getLogger("plugins.platforms.slack.adapter")

ACCOUNTS_FILE = "slack_accounts.json"
CHANNEL_TEAMS_FILE = "slack_channel_teams.json"
LOCK_SCOPE = "slack-app-token"

_ACCOUNT_KEYS = ("name", "bot_token", "app_token")
_TOKEN_PREFIXES = (("bot_token", "xoxb-"), ("app_token", "xapp-"))


class SlackAccountsError(ValueError):
    """``slack_accounts.json`` is unreadable or malformed; the message never contains a token."""


@dataclass(frozen=True)
class SlackAccount:
    name: str
    bot_token: str
    app_token: str


def _parse_entry(index: int, entry: Any) -> SlackAccount:
    where = f"{ACCOUNTS_FILE} entry {index}"
    if not isinstance(entry, dict):
        raise SlackAccountsError(f"{where} must be an object with {', '.join(_ACCOUNT_KEYS)}")
    for key in sorted(set(entry) - set(_ACCOUNT_KEYS), key=str):
        close = difflib.get_close_matches(str(key), _ACCOUNT_KEYS, n=1)
        hint = f" (did you mean {close[0]!r}?)" if close else f"; expected {', '.join(_ACCOUNT_KEYS)}"
        raise SlackAccountsError(f"{where} has unknown key {str(key)!r}{hint}")
    missing = [k for k in _ACCOUNT_KEYS if not isinstance(entry.get(k), str) or not entry[k].strip()]
    if missing:
        raise SlackAccountsError(f"{where} is missing {', '.join(missing)}")
    account = SlackAccount(**{k: entry[k].strip() for k in _ACCOUNT_KEYS})
    for key, prefix in _TOKEN_PREFIXES:
        if not getattr(account, key).startswith(prefix):
            raise SlackAccountsError(f"{ACCOUNTS_FILE} account {account.name!r}: {key} must start with {prefix}")
    return account


def parse_slack_accounts(raw: Any, *, primary_app_token: str = "") -> tuple[SlackAccount, ...]:
    """Validate the decoded file. Each account is its own Slack app, so names and app tokens are
    unique and none reuses the primary ``SLACK_APP_TOKEN`` (one app token = one Socket Mode slot)."""
    if not isinstance(raw, list):
        raise SlackAccountsError(f"{ACCOUNTS_FILE} must hold a JSON list of accounts")
    accounts: list[SlackAccount] = []
    for index, entry in enumerate(raw):
        account = _parse_entry(index, entry)
        if any(a.name == account.name for a in accounts):
            raise SlackAccountsError(f"{ACCOUNTS_FILE} names account {account.name!r} twice")
        taken = {a.app_token for a in accounts} | {primary_app_token}
        if account.app_token in taken:
            raise SlackAccountsError(
                f"{ACCOUNTS_FILE} account {account.name!r} reuses an app_token already in use "
                "(SLACK_APP_TOKEN or another account); each Slack app needs its own")
        accounts.append(account)
    return tuple(accounts)


def load_slack_accounts(
    home: Path, *, primary_app_token: str = "", warn_permissions: bool = True,
) -> tuple[SlackAccount, ...]:
    """Accounts from ``home/slack_accounts.json``; ``()`` when the file does not exist."""
    path = home / ACCOUNTS_FILE
    if not path.exists():
        return ()
    if warn_permissions:
        from utils import warn_if_credential_file_broadly_readable
        warn_if_credential_file_broadly_readable(path, label="[Slack]", log=logger)
    try:
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError) as exc:  # JSONDecodeError names a position, never the content
        raise SlackAccountsError(f"cannot read {path}: {exc}") from exc
    return parse_slack_accounts(raw, primary_app_token=primary_app_token)


def account_bot_tokens(home: Path) -> tuple[str, ...]:
    """Bot tokens for outbound-only callers (standalone send). A broken file adds nothing here:
    the gateway's ``connect()`` is where it is reported."""
    try:
        return tuple(a.bot_token for a in load_slack_accounts(home, warn_permissions=False))
    except SlackAccountsError:
        return ()


def merge_tokens(tokens: Sequence[str], extra: Iterable[str]) -> list[str]:
    """``tokens`` then each new ``extra`` token, order kept, duplicates dropped."""
    merged = list(tokens)
    merged.extend(t for t in dict.fromkeys(extra) if t not in merged)
    return merged


# --- app-token locks -------------------------------------------------------------------------


def release_account_locks(identities: Iterable[str]) -> None:
    from gateway.status_scoped_locks import release_scoped_lock
    for identity in identities:
        release_scoped_lock(LOCK_SCOPE, identity)


def _lock_conflict_message(account: SlackAccount, existing: Any) -> str:
    from gateway.status import scoped_lock_owner_label
    owner_pid = existing.get("pid") if isinstance(existing, dict) else None
    owner_profile = scoped_lock_owner_label(existing)
    pid_part = f" (PID {owner_pid})" if owner_pid else ""
    holder = f" by the '{owner_profile}' profile gateway{pid_part}" if owner_profile else pid_part
    remedy = (f" Stop that gateway first (hermes --profile {owner_profile} gateway stop)."
              if owner_profile else " Stop the other gateway first.")
    return f"Slack app token of account {account.name!r} already in use{holder}.{remedy}"


def acquire_account_locks(accounts: Sequence[SlackAccount]) -> tuple[tuple[str, ...], Optional[str]]:
    """Take every account's ``slack-app-token`` lock, all or nothing: ``(held, None)``, or
    ``((), message)`` with any lock taken here released again."""
    from gateway.status import acquire_scoped_lock
    from gateway.status_lock_dir import ScopedLockDirUnusable
    held: list[str] = []
    for account in accounts:
        try:
            acquired, existing = acquire_scoped_lock(
                LOCK_SCOPE, account.app_token, metadata={"platform": "slack", "account": account.name})
        except ScopedLockDirUnusable as exc:
            release_account_locks(held)
            return (), (f"Slack app token lock of account {account.name!r} cannot be taken: the "
                        f"gateway lock directory {exc.filename} is not usable by this user")
        if not acquired:
            release_account_locks(held)
            return (), _lock_conflict_message(account, existing)
        held.append(account.app_token)
    return tuple(held), None


# --- socket teardown and health probes (shared with the primary socket) ----------------------

# SocketModeClient's background tasks (getattr-looked-up so an SDK rename degrades to a no-op).
_SOCKET_CLIENT_TASK_ATTRS = ("current_session_monitor", "message_processor", "message_receiver")
# Teardown wait cap: a task wedged in a network call must not hold up shutdown.
_SOCKET_TASK_CANCEL_TIMEOUT_S = 3.0


async def _cancel_socket_tasks(tasks: Any) -> None:
    """Cancel Socket Mode tasks and await them (bounded); unawaited cancel still races the work."""
    live = [
        task
        for task in tasks
        if task is not None
        and callable(getattr(task, "cancel", None))
        and not (callable(getattr(task, "done", None)) and task.done())]
    for task in live:
        task.cancel()
    pending = set(live)
    if not pending:
        return
    done, still_running = await asyncio.wait(pending, timeout=_SOCKET_TASK_CANCEL_TIMEOUT_S)
    for task in done:
        if task.cancelled():
            continue
        if task.exception() is not None:  # pragma: no cover - defensive logging
            logger.debug("[Slack] Socket Mode task failed while stopping", exc_info=task.exception())
    if still_running:  # pragma: no cover - defensive logging
        logger.warning(
            "[Slack] %d Socket Mode task(s) did not stop within %.1fs", len(still_running),
            _SOCKET_TASK_CANCEL_TIMEOUT_S)



async def socket_transport_connected(handler: Any) -> Optional[bool]:
    """Best-effort check of a Socket Mode handler's transport; ``None`` when it cannot tell."""
    state = getattr(getattr(handler, "client", None), "is_connected", None)
    if state is None:
        return None
    try:
        value = state() if callable(state) else state
        if asyncio.iscoroutine(value):
            value = await value
        return bool(value)
    except Exception:  # pragma: no cover - optional client API
        logger.debug("[Slack] Could not inspect Socket Mode transport state", exc_info=True)
        return None


def socket_ping_pong_stale(
    handler: Any, started_monotonic: Optional[float], *, first_ping_grace_s: float, stale_factor: float,
) -> bool:
    """No recent ping/pong on the transport. Slack pings every ``ping_interval`` even when idle,
    and a client stuck on a closed session can still report ``is_connected()``, so staleness is
    the reliable "wedged" signal. Non-numeric attrs (mocked clients) never reconnect."""
    client = getattr(handler, "client", None)
    if client is None:
        return False
    ping_interval = getattr(client, "ping_interval", None)
    if not isinstance(ping_interval, (int, float)) or ping_interval <= 0:
        return False
    last = getattr(client, "last_ping_pong_time", None)
    if last is None:
        # No ping yet: healthy right after (re)connect until the grace window elapses.
        grace = max(first_ping_grace_s, ping_interval * 2)
        return started_monotonic is not None and (time.monotonic() - started_monotonic) > grace
    if not isinstance(last, (int, float)):
        return False
    return (time.time() - last) > (ping_interval * stale_factor)


# --- extra Socket Mode connections ------------------------------------------------------------


@dataclass
class _AccountSocket:
    account: SlackAccount
    handler: Any = None
    task: Optional[asyncio.Task] = None
    started_monotonic: Optional[float] = None


class SlackAccountSockets:
    """The extra accounts' Socket Mode handlers; the adapter keeps owning the primary one.

    ``new_handler(app_token)`` builds an ``AsyncSocketModeHandler`` on the adapter's app. Teardown
    follows the primary socket's order: ``SocketModeClient.connect()`` retries forever on a closed
    session, so every task that can reach it dies before ``close_async()``.
    """

    def __init__(
        self, accounts: Sequence[SlackAccount] = (), *,
        new_handler: Optional[Callable[[str], Any]] = None,
    ) -> None:
        self._sockets = [_AccountSocket(a) for a in accounts]
        self._new_handler = new_handler
        self.lock_identities: tuple[str, ...] = ()

    @property
    def accounts(self) -> tuple[SlackAccount, ...]:
        return tuple(s.account for s in self._sockets)

    def handlers(self) -> list[Any]:
        return [s.handler for s in self._sockets]

    def _start_one(self, socket: _AccountSocket) -> None:
        socket.handler = self._new_handler(socket.account.app_token)
        socket.task = asyncio.create_task(socket.handler.start_async())
        socket.started_monotonic = time.monotonic()

    async def _stop_one(self, socket: _AccountSocket) -> None:
        handler, task = socket.handler, socket.task
        socket.handler = socket.task = None
        if handler is None and task is None:
            return
        client = getattr(handler, "client", None)
        await _cancel_socket_tasks([task] + [getattr(client, attr, None) for attr in _SOCKET_CLIENT_TASK_ATTRS])
        if handler is not None:
            try:
                await handler.close_async()
            except Exception as e:  # pragma: no cover - defensive logging
                logger.warning("[Slack] Error closing Socket Mode handler of account %s: %s",
                               socket.account.name, e, exc_info=True)

    def start(self) -> None:
        for socket in self._sockets:
            self._start_one(socket)
            logger.info("[Slack] Socket Mode started for account %s", socket.account.name)

    async def stop(self) -> None:
        for socket in self._sockets:
            await self._stop_one(socket)

    async def _unhealthy_reason(self, socket: _AccountSocket, first_ping_grace_s: float,
                                stale_factor: float) -> Optional[str]:
        if socket.task is None:
            return "socket task missing"
        if socket.task.done():
            return "socket task stopped"
        if await socket_transport_connected(socket.handler) is False:
            return "transport disconnected"
        if socket_ping_pong_stale(socket.handler, socket.started_monotonic,
                                  first_ping_grace_s=first_ping_grace_s, stale_factor=stale_factor):
            return "ping/pong stale"
        return None

    async def heal(self, *, first_ping_grace_s: float, stale_factor: float) -> None:
        """Restart every account socket whose task died or whose transport went quiet."""
        for socket in self._sockets:
            reason = await self._unhealthy_reason(socket, first_ping_grace_s, stale_factor)
            if reason is None:
                continue
            logger.warning("[Slack] Socket Mode of account %s unhealthy (%s); reconnecting",
                           socket.account.name, reason)
            await self._stop_one(socket)
            try:
                self._start_one(socket)
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.error("[Slack] Socket Mode reconnect of account %s failed: %s",
                             socket.account.name, exc, exc_info=True)


NO_ACCOUNT_SOCKETS = SlackAccountSockets()


# --- persisted channel → workspace claims -----------------------------------------------------


class ChannelTeamStore:
    """``slack_channel_teams.json``: ``{channel_id: [team_id, ...]}``, oldest channel first.

    A cache, not configuration: an unreadable file starts empty. Every workspace that claimed a
    channel is kept, so the adapter's "drop ambiguous ids" rule survives a restart."""

    def __init__(self, path: Path, max_entries: int) -> None:
        self._path = path
        self._max = max_entries
        self._claims = self._read()

    def _read(self) -> dict[str, list[str]]:
        try:
            raw = json.loads(self._path.read_text(encoding="utf-8-sig"))
        except FileNotFoundError:
            return {}
        except (OSError, ValueError) as exc:
            logger.warning("[Slack] Ignoring unreadable %s: %s", self._path, exc)
            return {}
        if not isinstance(raw, dict):
            return {}
        return {str(ch): [str(t) for t in teams if t] for ch, teams in raw.items()
                if ch and isinstance(teams, list)}

    def claims(self) -> list[tuple[str, str]]:
        return [(channel, team) for channel, teams in self._claims.items() for team in teams]

    def record(self, channel_id: str, team_id: str) -> None:
        teams = self._claims.setdefault(channel_id, [])
        if team_id in teams:
            return
        teams.append(team_id)
        while len(self._claims) > self._max:
            self._claims.pop(next(iter(self._claims)))
        from utils.files import atomic_json_write
        try:
            atomic_json_write(self._path, self._claims)
        except OSError as exc:
            logger.warning("[Slack] Could not persist %s: %s", self._path, exc)
