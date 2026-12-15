# Slack multi-workspace (several Slack apps, one gateway)

Fork-local feature on the `feature/multi-workspace` bookmark, implementing
[NousResearch/hermes-agent#10099](https://github.com/NousResearch/hermes-agent/issues/10099).
One gateway process takes part in several Slack workspaces at once (messages, slash commands,
approval/clarify buttons, plugin handlers), each through its **own Slack app**.

## Setup

1. **Primary app — unchanged.** `SLACK_BOT_TOKEN` (`xoxb-`) and `SLACK_APP_TOKEN` (`xapp-`) in
   the profile's `.env` stay the primary workspace. They are **required**: without
   `SLACK_BOT_TOKEN` the gateway never enables Slack and the accounts file is never read.
2. **One Slack app per extra workspace.** Create it from the same manifest
   (`hermes slack manifest`), enable Socket Mode, create an app-level token with
   `connections:write`, install it to that workspace, invite the bot to its channels.
3. **List the extra apps** in `<HERMES_HOME>/slack_accounts.json` (`~/.hermes/` for the default
   profile; each profile has its own file):

   ```json
   [
     {"name": "partner",  "bot_token": "xoxb-...", "app_token": "xapp-..."},
     {"name": "customer", "bot_token": "xoxb-...", "app_token": "xapp-..."}
   ]
   ```

   ```bash
   chmod 600 ~/.hermes/slack_accounts.json   # plaintext tokens; a broader mode logs a warning
   hermes gateway restart                     # the file is read on connect only
   ```

4. **Allow users from every workspace.** `SLACK_ALLOWED_USERS` and all `platforms.slack.*`
   settings apply to every workspace. Member IDs are per workspace, so list each workspace's IDs.

So: env pair = primary app (always connected); each file entry = one more app on top.

## Rules and failure modes

| Situation | Result |
|---|---|
| No `slack_accounts.json` | Exactly the upstream behaviour: one app, one socket. |
| Entry missing a field, wrong prefix (`xoxb-` / `xapp-`), duplicate `name` | Slack does not connect; permanent error naming the entry (never a token). |
| An entry reuses `SLACK_APP_TOKEN` or another entry's `app_token` | Same: one app token = one Socket Mode slot. |
| Another gateway (any profile) holds an account's app token | Slack does not connect (retryable); the error names the account and the holder. Locks are all-or-nothing. |
| An account's bot token fails `auth.test` | Slack does not connect (same as a bad `SLACK_BOT_TOKEN`). |
| An account socket dies or goes quiet | The Socket Mode watchdog reconnects that socket alone. |

Comma-separated `SLACK_BOT_TOKEN` (one app distributed to several workspaces, one app token)
still works and can be combined with the file. Use the file when the workspaces have
**separate apps**.

## How it works

- **One `AsyncApp`, N sockets.** The adapter keeps a single Bolt `AsyncApp` built on the primary
  bot token. The primary socket and one `AsyncSocketModeHandler` per account all dispatch into
  it. Every listener resolves its Web API client from the event's `team_id`
  (`_get_client(channel, team_id)` → `_team_clients`), never from Bolt's injected
  `client`/`say`, so core and plugin handlers serve every workspace without per-app wiring.
  Acks travel back over the socket that delivered the envelope.
- **Workspace clients.** Account bot tokens are merged into the bot-token list, so `connect()`
  runs `auth.test` on each and registers its `team_id` → client, bot user id and name, exactly
  like a comma-separated token.
- **Locks.** Each account takes a `slack-app-token` scoped lock on its app token (metadata
  `{"platform": "slack", "account": name}`), separate from the base class's single
  platform lock, which still guards `SLACK_APP_TOKEN`. Released on disconnect and on any
  failed connect.
- **Channel → workspace persistence.** With accounts configured, every learned
  `(channel, team)` claim is written to `<HERMES_HOME>/slack_channel_teams.json` and replayed on
  connect, so a send after a restart (cron, home channel) still uses the owning workspace's
  token. Every claimant is kept, so a channel id seen in two workspaces stays ambiguous (no
  wrong-workspace guess). The file is a cache: unreadable means empty.
- **Standalone sends** (cron with the gateway down) also try the account bot tokens.

## Code map

| File | Role |
|---|---|
| `plugins/platforms/slack/accounts.py` | Parsing/validation, all-or-nothing locks, `SlackAccountSockets` (start/stop/heal), `ChannelTeamStore`; also the Socket Mode teardown helper and health probes shared with the primary socket. |
| `plugins/platforms/slack/adapter_socket_lifecycle.py` | Adapter glue: `_load_slack_accounts`, `_claim_slack_accounts`, `_close_slack_accounts`, `_heal_account_sockets`; `stop_inbound` also closes account sockets. |
| `plugins/platforms/slack/adapter.py` | Hooks only: `connect()` (load, claim, start, cleanup), `disconnect()`, watchdog tick, `_remember_channel_team` persistence, `_new_socket_handler`, standalone send. |
| `tests/plugins/platforms/slack/test_accounts.py` | Behaviour contracts, driven through `connect()` with real scoped locks and a temp `HERMES_HOME`. |
| `website/docs/user-guide/messaging/slack.md` | User docs, § Multiple Workspaces. |

## Invariants when changing it

- Listeners must keep routing by the event's `team_id`. A handler that used Bolt's injected
  `client`/`say` would answer every workspace with the primary token.
- A new Socket Mode stop path (drain, disconnect, failed start) must stop the account sockets
  too, and release their locks wherever the primary lock is released.
- Error messages and logs name accounts, never tokens.
- Keep `adapter.py` hooks thin: it is far over the file-size ratchet, so growth there fails
  `scripts/check`; new logic belongs in `accounts.py` / `adapter_socket_lifecycle.py`.

## Maintaining the branch

```bash
jj git fetch
jj rebase -b cray -d main@origin          # carries cray and feature/multi-workspace along
scripts/run_tests.sh tests/plugins/platforms/slack tests/gateway/test_slack.py \
  tests/gateway/test_slack_socket_reconnect_heal.py
```

Conflicts are most likely in `adapter.py`'s `connect()` / `disconnect()` / watchdog loop and in
`_start_socket_mode_handler`. If upstream lands its own multi-workspace support, compare and
drop this one: `jj abandon feature/multi-workspace`, delete `slack_accounts.json` handling from
your setup, and keep the env pair.

The pointer to this file lives in `plugins/platforms/slack/AGENTS.md`, which loads whenever an
agent works in the Slack plugin. The root `AGENTS.md` has no room for it: the root plus
`gateway/AGENTS.md` already sit at the 30,600-character chain cap
(`scripts/ci/check_agents_md_size.py`), so any root addition fails `scripts/check`.
