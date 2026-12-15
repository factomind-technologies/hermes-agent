# Slack plugin

**Fork-local multi-workspace support** (several Slack apps, one gateway; `slack_accounts.json`):
read `MULTI-WORKSPACE.md` at the repo root before touching `connect()`, `disconnect()`, the Socket
Mode watchdog or `accounts.py`. Listeners must route by the event's `team_id`; every socket stop
path also stops the account sockets and releases their app-token locks.
