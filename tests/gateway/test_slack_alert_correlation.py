"""Exercise Slack ingress with a timed, opt-in incident digest."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from gateway.config import PlatformConfig
from gateway.bot_loop_guard import BotLoopGuard, BotLoopGuardSettings
from gateway.platforms.event import MessageEvent
from gateway.run import GatewayRunner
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
        assert channel == CHANNEL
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
        assert digest.reply_expected is True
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
async def test_unmentioned_app_incidents_reach_gateway_admission_in_their_own_threads(correlator_api):
    adapter = make_adapter()
    runner = object.__new__(GatewayRunner)
    runner._scale_to_zero_note_real_inbound = lambda: None
    runner._hm_pre_gateway_dispatch_hook = AsyncMock(side_effect=lambda event, source: event)
    runner._is_user_authorized_for_source = lambda source, *, allow_adapter_delegation=True: True
    runner._adapter_profile_for_source = lambda source: ""
    runner._bot_loop_guard = BotLoopGuard(settings=BotLoopGuardSettings)
    admitted = []

    async def admit(event):
        if await runner._hm_admit_event(event) is not None:
            assert event.source.is_bot and event.source.user_id is None
            assert event.reply_expected is True and not event.allow_gateway_control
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
                "channel": CHANNEL, "channel_type": "channel", "ts": ts,
                "text": "oms-13 | :rotating_light: Client Disconnected | oms13-readonly-probe",
            })
        await asyncio.wait_for(asyncio.gather(*adapter._alert_client._tasks), timeout=5)
        assert admitted == timestamps
        assert await runner._hm_admit_event(MessageEvent(text="bot follow-up", source=peer)) is None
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
