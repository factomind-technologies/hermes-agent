"""Exercise Slack ingress with a timed, opt-in incident digest."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from gateway.config import GatewayConfig, HomeChannel, Platform, PlatformConfig
from gateway.bot_loop_guard import BotLoopGuard, BotLoopGuardSettings
from gateway.platforms.event import MessageEvent
from gateway.run import GatewayRunner
from gateway.session_envelope import check_native_route, snapshot_native
from persistence.core.errors import AuthorityRefusal
from plugins.platforms.slack import alert_client
from plugins.platforms.slack.adapter import SlackAdapter, _apply_yaml_config


CHANNEL = "CLOGS"
BOT = "U123BOT"


def make_adapter(dependencies=None):
    extra = _apply_yaml_config({}, {"alert_correlation": {
        "channels": [CHANNEL], "window_seconds": 1, "socket_path": "/fake/correlator.sock",
        "dependencies": ({"checkout": ["postgres"], "postgres": [], "search": []}
                         if dependencies is None else dependencies),
    }}) or {}
    extra.update({"require_mention": False, "allow_bots": "all", "reactions": False})
    adapter = SlackAdapter(PlatformConfig(enabled=True, extra=extra))
    adapter._bot_user_id = BOT
    adapter._running = True
    adapter._resolve_user_name = AsyncMock(return_value="Test User")
    adapter._resolve_channel_name = AsyncMock(return_value="logs")
    adapter._resolve_user_is_bot = AsyncMock(return_value=False)
    adapter._fetch_thread_context = AsyncMock(return_value="")
    return adapter


@pytest.fixture(autouse=True)
def correlator_api(monkeypatch):
    async def respond(socket_path, channel, request_id, observations, config, overflow):
        assert socket_path == "/fake/correlator.sock"
        # The gateway tests exercise dispatch and normalization, not the standalone grouping engine.
        return [alert_client.IncidentSummary(
            tuple(item.ts for item in observations),
            f"[Slack incident digest: {len(observations)} normalized observation(s)]",
        )]

    api = AsyncMock(side_effect=respond)
    monkeypatch.setattr(alert_client, "request_incident_digest", api)
    return api


def message(ts, text, **fields):
    return {"type": "message", "channel": CHANNEL, "channel_type": "channel",
            "user": "U123USER", "client_msg_id": ts, "text": text, "ts": ts, **fields}


@pytest.mark.asyncio
async def test_slack_forwards_normalized_windows_before_agent_ingress(correlator_api):
    adapter = make_adapter()
    delivered = asyncio.Queue()
    adapter.handle_message = AsyncMock(side_effect=delivered.put)
    try:
        await adapter._handle_slack_message(message("100.001", "service=postgres database connection refused"))
        await adapter._handle_slack_message(message(
            "100.002", '{"service":"checkout","error":"failed to connect","password":"raw-secret"}',
        ))
        await adapter._handle_slack_message(message("100.003", "service=search connection refused"))
        await adapter._handle_slack_message(message("100.004", "service=postgres disk full"))
        await adapter._handle_slack_message(message("10.005", "service=postgres failed to connect"))
        assert delivered.empty(), "raw logging messages must not start agent turns"
        digest = await asyncio.wait_for(delivered.get(), timeout=3)
        assert "5 normalized observation(s)" in digest.text
        correlator_api.assert_awaited_once()
        observations = correlator_api.await_args.args[3]
        assert [(item.service, item.symptom) for item in observations] == [
            ("postgres", "connectivity"), ("checkout", "connectivity"), ("search", "connectivity"),
            ("postgres", "disk pressure"), ("postgres", "connectivity"),
        ]
        assert "raw-secret" not in repr(observations)
        assert digest.raw_message is None
        assert digest.source.chat_id == CHANNEL
        assert digest.reply_expected is False
        assert not digest.allow_gateway_control
        assert delivered.empty()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("reply_text", [
    "follow-up without a mention",
    "<@UOTHER> please check this",
    "<!here> please check this",
    "> <@U123BOT> quoted message\nfollow-up",
    "`<@U123BOT>` in code",
    "hey tank, please check this",
])
async def test_thread_mention_gate_runs_before_incident_correlation(correlator_api, reply_text):
    adapter = make_adapter()
    adapter.config.extra.update({"thread_require_mention": True, "mention_patterns": ["hey tank"]})
    adapter.handle_message = AsyncMock()
    try:
        await adapter._handle_slack_message(message("100.001", "service=postgres disk full"))
        await adapter._handle_slack_message(message("100.002", reply_text, thread_ts="100.001"))
        await adapter._handle_slack_message(message(
            "100.003", f"<@{BOT}> what changed?", thread_ts="100.001"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        correlator_api.assert_awaited_once()
        assert [item.ts for item in correlator_api.await_args.args[3]] == ["100.001"]
        direct, digest = [call.args[0] for call in adapter.handle_message.await_args_list]
        assert direct.text == "what changed?" and direct.source.thread_id == "100.001"
        assert digest.adapter_generated_report and digest.reply_anchor_override == "100.001"
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_unmentioned_app_incidents_reach_gateway_admission_in_their_own_threads(correlator_api, monkeypatch):
    adapter = make_adapter()
    monkeypatch.setenv("SLACK_ALLOW_BOTS", "all")
    adapter._team_clients["TTEST"] = object()
    runner = object.__new__(GatewayRunner)
    runner.config = GatewayConfig(multiplex_profiles=False)
    runner.adapters = {Platform.SLACK: adapter}
    runner.session_store = SimpleNamespace(  # type: ignore[assignment]
        _generate_session_key=lambda source: source.thread_id,
        lookup_by_session_key=lambda route: SimpleNamespace(session_id=route),
    )
    runner._scale_to_zero_note_real_inbound = lambda: None
    runner._hm_pre_gateway_dispatch_hook = AsyncMock(side_effect=lambda event, source: event)
    runner._bot_loop_guard = BotLoopGuard(settings=lambda: BotLoopGuardSettings(max_events=3), clock=lambda: 1000)
    adapter.set_authorization_check(lambda user_id, chat_type, chat_id, **kwargs: runner._is_user_authorized_for_source(
        adapter.build_source(chat_id=chat_id or "", chat_type=chat_type or "group", user_id=user_id, **kwargs)))
    admitted = []
    snapshots = []

    async def admit(event):
        if await runner._hm_admit_event(event) is not None:
            assert event.source.is_bot and event.source.user_id in (None, "UAPPBOT")
            assert event.reply_expected is False and not event.allow_gateway_control
            snapshots.append((snapshot_native(runner, event), event.source))
            admitted.append(adapter._resolve_thread_ts(
                event.reply_anchor_override, {"thread_id": event.source.thread_id}))

    adapter.handle_message = admit
    # Repeated, unclassified summaries for separate incidents in the same window.
    timestamps = [f"100.00{i}" for i in range(1, 7)]
    correlator_api.side_effect = lambda socket, channel, request, observations, config, overflow: [
        alert_client.IncidentSummary((item.ts,), "[Slack incident digest: symptom unclassified]")
        for item in observations
    ]
    try:
        peer = adapter.build_source(chat_id=CHANNEL, chat_type="group", user_id="UPEER", is_bot=True)
        assert await runner._hm_admit_event(MessageEvent(text="question", source=peer)) is not None
        runner._note_bot_reply(peer)
        for ts in timestamps:
            await adapter._handle_slack_message({
                "type": "message", "subtype": "bot_message", "bot_id": "B123MONITOR",
                "channel": CHANNEL, "channel_type": "channel", "team": "TTEST", "ts": ts,
                "text": "oms-13 | :rotating_light: Client Disconnected | oms13-readonly-probe",
            })
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=5)
        assert admitted == timestamps
        assert await runner._hm_admit_event(MessageEvent(text="bot follow-up", source=peer)) is None
        other = adapter.build_source(chat_id=CHANNEL, chat_type="group", user_id="UOTHER", is_bot=True)
        assert await runner._hm_admit_event(MessageEvent(text="ordinary bot message", source=other)) is not None
        assert await runner._hm_admit_event(MessageEvent(text="[Slack incident digest] imitation", source=other)) is None
        assert not runner._is_user_authorized_for_source(other), "ordinary bot traffic must still trip cooldown"
        for payload, source in snapshots:
            await check_native_route(runner, payload, source.thread_id, source, adapter)
        # Both app identities must enter while conversational traffic is in cooldown.
        for ts, author in (("100.007", {}), ("100.008", {"user": "UAPPBOT"})):
            await adapter._handle_slack_message({
                "type": "message", "subtype": "bot_message", "bot_id": "B123MONITOR",
                "channel": CHANNEL, "channel_type": "channel", "team": "TTEST", "ts": ts, "text": "disk full", **author,
            })
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=5)
        assert sorted(admitted) == [*timestamps, "100.007", "100.008"]
        # An unattended report must not run once bot or channel policy changes.
        payload, source = snapshots[0]
        adapter.config.extra["allow_bots"] = "mentions"
        monkeypatch.setenv("SLACK_ALLOW_BOTS", "mentions")
        with pytest.raises(AuthorityRefusal, match="permission_denied"):
            await check_native_route(runner, payload, source.thread_id, source, adapter)
        monkeypatch.setenv("SLACK_ALLOW_BOTS", "all")
        adapter.config.extra.update(allow_bots="all", allowed_channels=["CDIFFERENT"])
        with pytest.raises(AuthorityRefusal, match="permission_denied"):
            await check_native_route(runner, payload, source.thread_id, source, adapter)
        adapter.config.extra.pop("allowed_channels")
        assert source.scope_id == "TTEST"
        adapter._team_clients.pop("TTEST")
        with pytest.raises(AuthorityRefusal, match="permission_denied"):
            await check_native_route(runner, payload, source.thread_id, source, adapter)
        adapter._team_clients["TTEST"] = object()
        adapter._channel_name_cache[("TTEST", CHANNEL)] = "logs"
        for destination in (CHANNEL, "#logs"):
            adapter.config.home_channel = HomeChannel(platform=Platform.SLACK, chat_id=destination, name="home")
            with pytest.raises(AuthorityRefusal, match="permission_denied"):
                await check_native_route(runner, payload, source.thread_id, source, adapter)
        adapter.config.home_channel = HomeChannel(platform=Platform.SLACK, chat_id="#other", name="home")
        adapter._channel_name_cache.clear()
        adapter._app = SimpleNamespace()  # type: ignore[assignment]
        client = SimpleNamespace(conversations_info=AsyncMock(return_value={"ok": True, "channel": {"name": "logs"}}))
        adapter._team_clients["TTEST"] = client
        adapter._resolve_channel_name = SlackAdapter._resolve_channel_name.__get__(adapter)
        await check_native_route(runner, payload, source.thread_id, source, adapter)
        client.conversations_info.assert_awaited_once_with(channel=CHANNEL)
        client.conversations_info.return_value = {"ok": True, "channel": {"name": "other"}}
        with pytest.raises(AuthorityRefusal, match="permission_denied"):
            await check_native_route(runner, payload, source.thread_id, source, adapter)
        client.conversations_info.return_value = {"ok": False}
        with pytest.raises(AuthorityRefusal, match="permission_denied"):
            await check_native_route(runner, payload, source.thread_id, source, adapter)
        client.conversations_info.return_value = {"ok": True, "channel": {"name": "logs"}}
        await check_native_route(runner, payload, source.thread_id, source, adapter)
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_slack_incident_dispatch_has_its_own_rate_budget(correlator_api):
    adapter = make_adapter()
    adapter.handle_message = AsyncMock()
    adapter._incident_rate_guard = BotLoopGuard(settings=lambda: BotLoopGuardSettings(max_events=2), clock=lambda: 1000)
    correlator_api.side_effect = lambda socket, channel, request, observations, config, overflow: [
        alert_client.IncidentSummary((item.ts,), "[Slack incident digest]") for item in observations
    ]
    try:
        for i in range(4):
            await adapter._handle_slack_message(message(f"100.{i:03d}", "disk full", user=None, bot_id="B123MONITOR"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=5)
        assert [c.args[0].reply_anchor_override for c in adapter.handle_message.await_args_list] == ["100.000", "100.001"]
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_unlisted_labels_are_keyed_without_forwarding_raw_values(correlator_api):
    adapter = make_adapter(dependencies={})
    delivered = asyncio.Queue()
    adapter.handle_message = AsyncMock(side_effect=delivered.put)
    try:
        for ts, label in (("100.001", "unlisted-secret"), ("100.002", "unlisted-secret"), ("100.003", "other-service")):
            await adapter._handle_slack_message(message(ts, f"service={label} disk full"))
        digest = await asyncio.wait_for(delivered.get(), timeout=3)
        assert "3 normalized observation(s)" in digest.text
        first, second, other = correlator_api.await_args.args[3]
        assert first.service is None and first.service_key == second.service_key != other.service_key
        assert "unlisted-secret" not in repr((first, second, other))
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_stuck_orders_are_keyed_by_process_venue_and_market(correlator_api):
    adapter = make_adapter()
    adapter.handle_message = AsyncMock()

    def alert(process="gl-mmm-0009", venue="HyperLiquidSwap", market="IOTA-USDC-SWAP", order="0xabcd"):
        return (f"[06:47:29.016976][{process}] StuckOrder | {process} | {venue} | {market} | "
                f"BUY 193089@0.025916 | State:CANCEL_SUBMITTED | StuckFor:80.0min | OrderId:{order} | ExchOrderId:N/A")

    try:
        for i, text in enumerate((alert() + "\n" + alert(order="0xbeef"), alert(order="0xcafe"),
                                  alert(process="gl-mmm-0010"), alert(venue="OtherSwap"),
                                  alert(market="XMR-USDC-SWAP"),
                                  alert() + "\n" + alert(market="XMR-USDC-SWAP"), "StuckOrder documentation"), 1):
            await adapter._handle_slack_message(message(f"100.{i:03d}", text, user=None, bot_id="B123MONITOR"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=5)
        observations = correlator_api.await_args.args[3]
        first, repeat, *others, mixed, plain = observations
        assert first.symptom == repeat.symptom == "stuck order"
        assert first.service_key == repeat.service_key and first.service_key.startswith("#")
        assert len({item.service_key for item in (first, *others)}) == 4
        assert all(item.service is None for item in observations)
        assert mixed.symptom == "stuck order" and mixed.service_key is None
        assert plain.symptom is None and plain.service_key is None
        for raw in ("gl-mmm-0009", "hyperliquidswap", "iota-usdc-swap", "0xabcd"):
            assert raw not in repr(observations).lower()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_digest_keeps_unmarked_posts_and_labels_bot_block_text(correlator_api):
    adapter = make_adapter()
    delivered = asyncio.Queue()
    adapter.handle_message = AsyncMock(side_effect=delivered.put)
    try:
        await adapter._handle_slack_message(message("100.001", "routine health check succeeded"))
        await adapter._handle_slack_message(message(
            "100.002", "", subtype="bot_message", bot_id="B123MONITOR",
            blocks=[{"type": "section", "text": {"type": "mrkdwn", "text": "service=postgres disk full"}}],
        ))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        observations = {item.ts: item for call in correlator_api.await_args_list for item in call.args[3]}
        ordinary, observation = observations["100.001"], observations["100.002"]
        assert ordinary.ts == "100.001" and ordinary.symptom is None
        assert (observation.symptom, observation.service) == ("disk pressure", "postgres")
        assert {delivered.get_nowait().source.is_bot for _ in range(2)} == {False, True}
        assert delivered.empty()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_opted_in_app_alert_carries_original_root_evidence_not_sent_to_correlator(correlator_api):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["source_evidence_channels"] = [CHANNEL]
    adapter.handle_message = AsyncMock()
    text = "feed01 | hyperliquid:MANTA/USDC:USDC | 55619 | Feed delayed (32.4s). BBA mismatch persists."
    url_credential = "opaque-credential-761452"
    try:
        await adapter._handle_slack_message({
            "type": "message", "subtype": "bot_message", "bot_id": "B123MONITOR",
            "channel": CHANNEL, "channel_type": "channel", "ts": "100.001",
            "text": f"{text} https://example.invalid/chart?access_token={url_credential}&view=1",
        })
        await adapter._handle_slack_message(message("100.002", "not a root", thread_ts="100.001"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        submitted = correlator_api.await_args
        assert submitted is not None
        observations = submitted.args[3]
        assert [item.ts for item in observations] == ["100.001"]
        assert text not in repr(observations)
        adapter.handle_message.assert_awaited_once()
        digest = adapter.handle_message.await_args.args[0]
        assert digest.reply_anchor_override == "100.001"
        assert '"ts":"100.001"' in digest.text and '"thread_ts":null' in digest.text
        assert '"channel":"CLOGS"' in digest.text and text in digest.text
        assert url_credential not in digest.text and "view=1" in digest.text
        assert digest.raw_message is None and not digest.allow_gateway_control
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_unlisted_app_config_warning_has_structured_root_evidence(correlator_api):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["channels"] = ["*"]
    adapter.config.home_channel = HomeChannel(Platform.SLACK, "CHOME", "tank-home")
    adapter.handle_message = AsyncMock()
    text = ('[15:58:15.124513][fm-mmm-0001] KrxFepChannelHost | KrxFep.RxThreadCpus is ignored: '
            'KrxFep.ReceiveMode is "CallerPolled"; private-value '
            '[15:58:15.263384][fm-mmm-0001] VenueMaintenanceGate | DISABLED by config')
    try:
        await adapter._handle_slack_message(message("100.001", text, user=None, bot_id="BMONITOR"))
        await adapter._handle_slack_message(message("100.002", text, user=None, bot_id="BMONITOR", thread_ts="100.001"))
        await adapter._handle_slack_message(message("100.003", text, user=None, bot_id="BMONITOR", channel="CHOME"))
        await adapter._handle_slack_message(message("100.004", "hello, connectivity test", user=None, bot_id="BGREETING"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        events = {call.args[0].reply_anchor_override: call.args[0] for call in adapter.handle_message.await_args_list
                  if call.args[0].adapter_generated_report}
        assert set(events) == {"100.001", "100.004"}
        assert '"ts":"100.001","thread_ts":null,"alert_timestamps":["100.001"]' in events["100.001"].text
        assert '"findings":["krx_fep_rx_affinity_ignored_caller_polled","venue_maintenance_gate_disabled"]' in events["100.001"].text
        assert "private-value" not in events["100.001"].text and '"text":' not in events["100.001"].text
        assert "findings" not in events["100.004"].text
        assert all("private-value" not in repr(call.args[3]) for call in correlator_api.await_args_list)
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_wildcard_attaches_root_bot_provenance_without_exposing_body(correlator_api):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"].update(
        channels=["*"], non_source_evidence_channels=["CNOEVIDENCE"],
        source_evidence_channels=["CNOEVIDENCE"],
    )
    adapter.config.home_channel = HomeChannel(Platform.SLACK, "CHOME", "tank-home")
    adapter.handle_message = AsyncMock()
    body = "arbitrary opaque payload: private-value"
    try:
        for ts, channel, thread_ts in (
            ("100.001", CHANNEL, None), ("100.002", CHANNEL, "100.001"),
            ("100.003", "CHOME", None), ("100.004", "CNOEVIDENCE", None),
        ):
            event = message(ts, body, user=None, bot_id="BUNKNOWN", channel=channel)
            if thread_ts is not None:
                event["thread_ts"] = thread_ts
            await adapter._handle_slack_message(event)
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        digests = {call.args[0].reply_anchor_override: call.args[0].text
                   for call in adapter.handle_message.await_args_list if call.args[0].adapter_generated_report}
        assert set(digests) == {"100.001", "100.004"}
        assert '"bot_authored_root":true' in digests["100.001"]
        assert '"ts":"100.001","thread_ts":null,"alert_timestamps":["100.001"]' in digests["100.001"]
        assert "Slack adapter source evidence" not in digests["100.004"]
        assert all("private-value" not in digest for digest in digests.values())
        assert all("private-value" not in repr(call.args[3]) for call in correlator_api.await_args_list)
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_human_alert_in_opted_in_channel_has_no_source_evidence():
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["source_evidence_channels"] = [CHANNEL]
    adapter.handle_message = AsyncMock()
    try:
        await adapter._handle_slack_message(message("100.001", "Job Notifier: disk full; source-only text"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        adapter.handle_message.assert_awaited_once()
        assert adapter.handle_message.await_args is not None
        digest = adapter.handle_message.await_args.args[0]
        assert digest.reply_anchor_override == "100.001"
        assert "Slack adapter source evidence" not in digest.text
        assert "source-only text" not in digest.text
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("assignment", [
    "password=sample-db-value",
    'password="sample-db-value with spaces"',
    "password=`sample-db-value with spaces`",
    "db_password=sample-db-value id_token=sample-id-value",
    "DB-PASSWORD=sample-db-value PRIVATE_KEY=sample-id-value",
    "db_password: sample-db-value id_token: sample-id-value",
    "dbPassword=sample-db-value idToken=sample-id-value",
    '"dbPassword": "sample-db-value", "IDToken": "sample-id-value"',
])
async def test_source_evidence_redacts_credentials_alongside_https_link(assignment):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["source_evidence_channels"] = [CHANNEL]
    adapter.handle_message = AsyncMock()
    link = "https://example.invalid/runbook?view=1"
    try:
        await adapter._handle_slack_message(message(
            "100.001", f"{assignment} disk full; see <{link}|runbook> "
            "or https://example.invalid/chart?access_token=sample-url-value&view=2",
            bot_id="B123MONITOR",
        ))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        adapter.handle_message.assert_awaited_once()
        assert adapter.handle_message.await_args is not None
        digest = adapter.handle_message.await_args.args[0]
        assert "sample-db-value" not in digest.text and "sample-id-value" not in digest.text
        assert "with spaces" not in digest.text
        assert "disk full" in digest.text and link in digest.text
        assert "sample-url-value" not in digest.text and "view=2" in digest.text
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("scalar", ["|", ">-", "|2+", "", "!!str |", "&credential |", "# comment"])
async def test_source_evidence_omits_multiline_credential_excerpt(scalar):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["source_evidence_channels"] = [CHANNEL]
    adapter.handle_message = AsyncMock()
    try:
        await adapter._handle_slack_message(message(
            "100.001", f"disk full; see https://example.invalid/runbook\n"
            f"dbPassword: {scalar}\n  sample-block-credential\n  sample-second-line",
            bot_id="B123MONITOR",
        ))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        adapter.handle_message.assert_awaited_once()
        assert adapter.handle_message.await_args is not None
        digest = adapter.handle_message.await_args.args[0]
        assert "sample-block-credential" not in digest.text
        assert "sample-second-line" not in digest.text
        assert "Slack adapter source evidence" not in digest.text
        assert digest.reply_anchor_override == "100.001"
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_wildcard_correlates_unmarked_bot_posts_in_unlisted_channels(correlator_api):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["channels"] = ["*"]
    adapter.handle_message = AsyncMock()
    correlator_api.side_effect = None
    correlator_api.return_value = [alert_client.IncidentSummary(
        ("100.001",), "[Slack incident digest: 1 normalized observation(s)]",
    )]
    channel = "GUNLISTED"
    try:
        event = message(
            "100.001", "AccountBookStrategy not found in cache: example. Fetching from DB.",
            bot_id="B123MONITOR", subtype="bot_message",
        )
        await adapter._handle_slack_message(dict(event, channel=channel, channel_type="group"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        correlator_api.assert_awaited_once()
        submitted = correlator_api.await_args
        assert submitted is not None and submitted.args[1] == channel
        observation, = submitted.args[3]
        assert observation.ts == "100.001" and observation.symptom is None
        assert adapter.handle_message.await_args is not None
        digest = adapter.handle_message.await_args.args[0]
        assert digest.source.is_bot and digest.raw_message is None
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_wildcard_correlates_unmentioned_human_posts(correlator_api):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["channels"] = ["*"]
    adapter.config.extra["require_mention"] = True
    adapter.handle_message = AsyncMock()
    correlator_api.side_effect = None
    correlator_api.return_value = [alert_client.IncidentSummary(
        ("100.001",), "[Slack incident digest: 1 normalized observation(s)]",
    )]
    try:
        await adapter._handle_slack_message(dict(message("100.001", "hello there"), channel="CUNLISTED"))
        adapter.handle_message.assert_not_awaited()
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        correlator_api.assert_awaited_once()
        submitted = correlator_api.await_args
        assert submitted is not None and submitted.args[1] == "CUNLISTED"
        observation, = submitted.args[3]
        assert observation.ts == "100.001" and observation.symptom is None
        adapter.handle_message.assert_awaited_once()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_logging_channel_without_service_does_not_fall_back_to_local_grouping(correlator_api):
    adapter = make_adapter()
    del adapter.config.extra["alert_correlation"]["socket_path"]
    delivered = asyncio.Queue()
    adapter.handle_message = AsyncMock(side_effect=delivered.put)
    try:
        await adapter._handle_slack_message(message("100.001", "service=postgres disk full"))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(delivered.get(), timeout=1.2)
        correlator_api.assert_not_awaited()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_alerts_and_mentions_still_obey_existing_channel_and_sender_authorization():
    adapter = make_adapter()
    adapter.config.extra["allowed_channels"] = ["COTHER"]
    delivered = asyncio.Queue()
    adapter.handle_message = AsyncMock(side_effect=delivered.put)
    try:
        await adapter._handle_slack_message(message("100.001", "service=postgres disk full"))
        await adapter._handle_slack_message(message("100.002", "<!here> should be blocked"))
        adapter.config.extra["allowed_channels"] = [CHANNEL]
        adapter.set_authorization_check(lambda *args, **kwargs: False)
        await adapter._handle_slack_message(message("100.003", "service=postgres disk full"))
        await adapter._handle_slack_message(message("100.004", f"<@{BOT}> should be blocked"))
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(delivered.get(), timeout=1.2)
        adapter.handle_message.assert_not_awaited()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_quoted_mentions_and_slash_paths_do_not_send_raw_logs():
    adapter = make_adapter()
    adapter.handle_message = AsyncMock()
    try:
        for index, text in enumerate(("`<!here>` disk full", "&gt; <!here> disk full", "```\n<!here>\n``` disk full",
                                      f"`<@{BOT}>` disk full", f"> <@{BOT}> disk full", "/var/log disk full")):
            await adapter._handle_slack_message(message(f"100.00{index}", text))
        adapter.handle_message.assert_not_awaited()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_digest_does_not_mix_bot_and_human_principals_or_enter_a_live_thread_session():
    adapter = make_adapter()
    delivered = asyncio.Queue()
    adapter.handle_message = AsyncMock(side_effect=delivered.put)
    try:
        await adapter._handle_slack_message(message("100.001", "service=postgres disk full"))
        await adapter._handle_slack_message(message(
            "100.002", "service=postgres disk full", bot_id="B123MONITOR", subtype="bot_message",
        ))
        digests = [await asyncio.wait_for(delivered.get(), timeout=3) for _ in range(2)]
        assert {digest.source.is_bot for digest in digests} == {True, False}
        assert all("1 normalized observation(s)" in digest.text for digest in digests)
        assert {digest.reply_anchor_override for digest in digests} == {"100.001", "100.002"}
        for digest in digests:
            assert digest.source.thread_id != digest.reply_anchor_override
            assert adapter._resolve_thread_ts(None, {"thread_id": digest.source.thread_id}) == digest.reply_anchor_override
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_deletes_and_new_mentions_remove_pending_alerts_and_keep_a_live_anchor():
    adapter = make_adapter()
    delivered = asyncio.Queue()
    adapter.handle_message = AsyncMock(side_effect=delivered.put)
    try:
        for ts in ("100.001", "100.002", "100.003"):
            await adapter._handle_slack_message(message(ts, "service=postgres disk full"))
        await adapter._handle_slack_message(message("100.004", "", subtype="message_deleted", deleted_ts="100.001"))
        await adapter._handle_slack_message(message(
            "100.005", "", subtype="message_changed", message=message("100.002", f"<@{BOT}> investigate"),
        ))
        direct = await asyncio.wait_for(delivered.get(), timeout=0.5)
        assert direct.message_id == "100.002"
        digest = await asyncio.wait_for(delivered.get(), timeout=3)
        assert "1 normalized observation(s)" in digest.text
        assert digest.reply_anchor_override == "100.003"
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("delete_team", "delete_channel", "deleted_ts", "should_dispatch"),
    [
        ("TALERT", CHANNEL, "100.001", False),
        ("TOTHER", CHANNEL, "100.001", True),
        ("TALERT", "COTHER", "100.001", True),
        ("TALERT", CHANNEL, "100.0010", True),
    ],
    ids=["same-message", "other-workspace", "other-channel", "different-exact-timestamp"],
)
async def test_delete_while_alert_awaits_channel_resolution(
    correlator_api, delete_team, delete_channel, deleted_ts, should_dispatch,
):
    adapter = make_adapter()
    adapter.config.home_channel = HomeChannel(Platform.SLACK, "#tank-home", "tank-home")
    adapter._team_clients.update(TALERT=object(), TOTHER=object())
    adapter.config.extra["alert_correlation"]["channels"].append("COTHER")
    adapter.config.extra["alert_correlation"]["source_evidence_channels"] = [CHANNEL]
    adapter.handle_message = AsyncMock()
    resolving, resume = asyncio.Event(), asyncio.Event()

    async def resolve_channel_name(channel_id, *, team_id):
        assert (channel_id, team_id) == (CHANNEL, "TALERT")
        resolving.set()
        await resume.wait()
        adapter._channel_name_cache[(team_id, channel_id)] = "logs"
        return "logs"

    adapter._resolve_channel_name = AsyncMock(side_effect=resolve_channel_name)
    excerpt = "service=postgres disk full (original alert excerpt)"
    original = asyncio.create_task(adapter._handle_slack_message(
        message("100.001", excerpt, user=None, bot_id="B123MONITOR"),
        {"team_id": "TALERT"},
    ))
    try:
        await asyncio.wait_for(resolving.wait(), timeout=3)
        await adapter._handle_slack_message(message(
            "100.002", "", subtype="message_deleted", channel=delete_channel, deleted_ts=deleted_ts,
        ), {"team_id": delete_team})
        resume.set()
        await asyncio.wait_for(original, timeout=3)
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        if should_dispatch:
            correlator_api.assert_awaited_once()
            adapter.handle_message.assert_awaited_once()
            assert adapter.handle_message.await_args is not None
            digest = adapter.handle_message.await_args.args[0]
            assert (digest.source.scope_id, digest.reply_anchor_override) == ("TALERT", "100.001")
            assert excerpt in digest.text
        else:
            assert not adapter.handle_message.await_args_list, "deleted alert dispatched a digest"
            correlator_api.assert_not_awaited()
    finally:
        original.cancel()
        await asyncio.gather(original, return_exceptions=True)
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_alert_deletion_tombstones_keep_only_the_most_recent_deletions(monkeypatch, correlator_api):
    monkeypatch.setattr(alert_client, "_MAX_DELETED_ALERTS", 2)
    adapter = make_adapter()
    adapter.handle_message = AsyncMock()
    try:
        for event_ts, deleted_ts in (("100.011", "100.001"), ("100.012", "100.002"),
                                     ("100.013", "100.003")):
            await adapter._handle_slack_message(message(
                event_ts, "", subtype="message_deleted", deleted_ts=deleted_ts,
            ))
        for ts in ("100.001", "100.002", "100.003"):
            await adapter._handle_slack_message(message(ts, "disk full", user=None, bot_id="B123MONITOR"))
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=3)
        correlator_api.assert_awaited_once()
        assert correlator_api.await_args is not None
        assert [item.ts for item in correlator_api.await_args.args[3]] == ["100.001"]
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_deleted_root_cannot_dispatch_while_correlation_is_in_flight(correlator_api):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["source_evidence_channels"] = [CHANNEL]
    adapter.handle_message = AsyncMock()
    entered, resume = asyncio.Event(), asyncio.Event()

    async def paused_correlator(*args):
        entered.set()
        await resume.wait()
        return [alert_client.IncidentSummary(("100.001",), "disk pressure")]

    correlator_api.side_effect = paused_correlator
    try:
        await adapter._handle_slack_message(message("100.001", "service=postgres disk full"))
        await asyncio.wait_for(entered.wait(), timeout=3)
        await adapter._handle_slack_message(message("100.002", "", subtype="message_deleted", deleted_ts="100.001"))
        tasks = tuple(adapter._alert_client._tasks)
        resume.set()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=3)
        adapter.handle_message.assert_not_awaited()
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("mutation", ["delete_during_correlation", "edit_during_dispatch"])
async def test_inflight_mutation_preserves_surviving_incident_without_duplicate_dispatch(correlator_api, mutation):
    adapter = make_adapter()
    adapter.config.extra["alert_correlation"]["source_evidence_channels"] = [CHANNEL]
    entered, resume = asyncio.Event(), asyncio.Event()
    independent, superseded, survivor = "100.001", "100.002", "100.003"

    async def paused_correlator(socket, channel, request, observations, config, overflow):
        timestamps = tuple(item.ts for item in observations)
        if timestamps == (independent, superseded, survivor):
            if mutation == "delete_during_correlation":
                entered.set()
                await resume.wait()
            return [alert_client.IncidentSummary((independent,), "latency"),
                    alert_client.IncidentSummary((superseded, survivor), "stale paired incident")]
        return [alert_client.IncidentSummary(timestamps, "recomputed incident")]

    async def deliver(event):
        if mutation == "edit_during_dispatch" and event.reply_anchor_override == independent:
            entered.set()
            await resume.wait()

    correlator_api.side_effect = paused_correlator
    adapter.handle_message = AsyncMock(side_effect=deliver)
    try:
        await adapter._handle_slack_message(message(independent, "service=search timeout", bot_id="B123MONITOR"))
        await adapter._handle_slack_message(message(superseded, "service=postgres disk full (old content)", bot_id="B123MONITOR"))
        await adapter._handle_slack_message(message(survivor, "service=postgres disk full (surviving content)", bot_id="B123MONITOR"))
        await asyncio.wait_for(entered.wait(), timeout=3)
        if mutation == "delete_during_correlation":
            await adapter._handle_slack_message(message(
                "100.004", "", subtype="message_deleted", deleted_ts=superseded,
            ))
        else:
            await adapter._handle_slack_message(message(
                "100.004", "", subtype="message_changed",
                message=message(superseded, f"<@{BOT}> investigate", bot_id="B123MONITOR"),
            ))
        tasks = tuple(adapter._alert_client._tasks)
        resume.set()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=3)
        assert [tuple(item.ts for item in call.args[3]) for call in correlator_api.await_args_list] == [
            (independent, superseded, survivor), (survivor,),
        ]
        events = [call.args[0] for call in adapter.handle_message.await_args_list]
        digests = [event for event in events if event.adapter_generated_report]
        assert [event.reply_anchor_override for event in digests] == [independent, survivor]
        assert f'"alert_timestamps":["{survivor}"]' in digests[-1].text
        assert "surviving content" in digests[-1].text and "recomputed incident" in digests[-1].text
        direct = [event for event in events if not event.adapter_generated_report]
        assert [event.message_id for event in direct] == ([superseded] if mutation == "edit_during_dispatch" else [])
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
async def test_disconnect_does_not_admit_alerts_from_inflight_ingress():
    adapter = make_adapter()
    entered, resume, delivered = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def paused_bot_check(*args, **kwargs):
        entered.set()
        await resume.wait()
        return False

    # Only the late peer check is suspended; earlier authorization has already run.
    adapter._peer_bot_drop = AsyncMock(side_effect=paused_bot_check)
    adapter.handle_message = AsyncMock(side_effect=lambda event: delivered.set())
    ingress = asyncio.create_task(adapter._handle_slack_message(message("100.001", "service=postgres disk full")))
    await asyncio.wait_for(entered.wait(), timeout=2)
    await adapter.disconnect()
    resume.set()
    await ingress
    try:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(delivered.wait(), timeout=1.2)
    finally:
        await adapter.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize("text,blocks", [
    (f"<@{BOT}> investigate", []),
    (f"<@{BOT}|tank> investigate", []),
    ("<!here> investigate", []),
    ("<!here|@here> investigate", []),
    ("investigate", [{"type": "rich_text", "elements": [{"type": "rich_text_section", "elements": [
        {"type": "broadcast", "range": "here"},
    ]}]}]),
])
async def test_addressed_messages_bypass_correlation_and_mention_gate(text, blocks):
    adapter = make_adapter()
    adapter.config.extra["strict_mention"] = True
    adapter.config.extra["require_mention"] = True
    adapter.handle_message = AsyncMock()
    try:
        await adapter._handle_slack_message(message("100.001", "service=postgres disk full"))
        await adapter._handle_slack_message(message("100.002", text, blocks=blocks))
        sent = adapter.handle_message.call_args.args[0]
        adapter.handle_message.assert_awaited_once()
        assert "investigate" in sent.text
        assert sent.reply_expected is True
        assert sent.message_id == "100.002"
    finally:
        await adapter.disconnect()
