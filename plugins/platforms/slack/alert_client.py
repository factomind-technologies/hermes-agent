"""Normalize and batch Slack alerts for the standalone correlator."""

import asyncio
import json
import logging
import re
from collections import OrderedDict
from copy import copy
from dataclasses import dataclass, field
from pathlib import Path
from hashlib import sha256
from typing import Awaitable, Callable, Generic, Protocol, TypeVar
from uuid import uuid4

import aiohttp

logger = logging.getLogger(__name__)

INCIDENT_THREAD_PREFIX = "slack-incident-"

_MAX_ALERTS = 1024
_MAX_WINDOWS = 256
_MAX_DELETED_ALERTS = 4096
_MAX_RESPONSE_BYTES = 1_048_576
_CHANNEL = re.compile(r"[CG][A-Z0-9]{1,31}")
_LABEL = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
_TS = re.compile(r"[0-9]{1,12}\.[0-9]{1,6}")
_MMM_LOG_PREFIX = r"(?:^|\s)\[\d{2}:\d{2}:\d{2}\.\d{1,6}\]\[fm-mmm-\d+\]\s+"
# Project known sender formats into a closed vocabulary; never copy matched text or values.
_SOURCE_FINDINGS = tuple((kind, re.compile(pattern)) for kind, pattern in (
    ("krx_fep_rx_affinity_ignored_caller_polled", _MMM_LOG_PREFIX +
     r'KrxFepChannelHost\s*\|\s*KrxFep\.RxThreadCpus(?: \([^\r\n)]{0,300}\))? '
     r'is ignored: KrxFep\.ReceiveMode is "CallerPolled"'),
    ("venue_maintenance_gate_disabled", _MMM_LOG_PREFIX +
     r"VenueMaintenanceGate\s*\|\s*DISABLED by config\b"),
))


def project_source_findings(text: str) -> tuple[str, ...]:
    return tuple(kind for kind, pattern in _SOURCE_FINDINGS if pattern.search(text[:8192]))


_SERVICE = re.compile(
    r'''\b(?:service(?:_name)?|app)["']?\s*[=:][\s`*"']*([a-z0-9][a-z0-9_.-]{0,63})(?![a-z0-9_.-])''')
_STUCK_ORDER = re.compile(
    r"(?:^|\s)\[\d{2}:\d{2}:\d{2}\.\d{1,6}\]\[(gl-mmm-\d{1,12})\][ \t]+"
    r"stuckorder[ \t]*\|[ \t]*\1[ \t]*\|[ \t]*([a-z0-9][a-z0-9_.-]{0,63})[ \t]*"
    r"\|[ \t]*([a-z0-9][a-z0-9_.-]{0,63})[ \t]*\|[ \t]*(?:buy|sell)[ \t]+"
)
_SYMPTOMS = tuple((name, re.compile(pattern)) for name, pattern in (
    ("connectivity", r"connection refused|connection reset|failed to connect|unreachable|econnrefused|dns failure"),
    ("latency", r"time[ -]?out|timed out|deadline exceeded|high latency|slow request"),
    ("disk pressure", r"disk full|disk pressure|no space left|disk space"),
    ("memory pressure", r"out of memory|\boom(?:killed)?\b|memory pressure|heap exhausted"),
    ("cpu pressure", r"cpu (?:pressure|saturation|throttl|high)|high cpu"),
    ("availability", r"\b(?:5[0-9]{2}|unavailable|crashloopbackoff)\b|service down|health check failed"),
    ("rate limiting", r"\b429\b|rate.limit|too many requests"),
))


@dataclass(frozen=True)
class CorrelationConfig:
    channels: frozenset[str]
    window_seconds: int
    dependencies: dict[str, frozenset[str]]
    socket_path: str | None
    source_evidence_channels: frozenset[str] = frozenset()
    # None preserves existing deployments; an explicit list enables root provenance.
    non_source_evidence_channels: frozenset[str] | None = None

    @classmethod
    def parse(cls, value: object) -> "CorrelationConfig":
        raw = value if isinstance(value, dict) else {}
        channels = raw.get("channels")
        channels = channels if isinstance(channels, list) else []
        window = raw.get("window_seconds", 60)
        if type(window) is not int or not 1 <= window <= 600:
            logger.warning("[Slack] Invalid alert_correlation.window_seconds; using 60 seconds")
            window = 60
        graph = raw.get("dependencies")
        graph = graph if isinstance(graph, dict) else {}
        dependencies = {
            service: frozenset(dep for dep in deps if isinstance(dep, str) and _LABEL.fullmatch(dep))
            for service, deps in graph.items()
            if isinstance(service, str) and _LABEL.fullmatch(service) and isinstance(deps, list)
        }
        for dep in {dep for deps in dependencies.values() for dep in deps}:
            dependencies.setdefault(dep, frozenset())
        value = raw.get("socket_path")
        socket = str(Path(value).expanduser()) if isinstance(value, str) and value else None
        enabled = frozenset(c for c in channels if isinstance(c, str) and (c == "*" or _CHANNEL.fullmatch(c)))
        if enabled and not socket:
            logger.warning("[Slack] Alert correlation channels have no socket_path; unaddressed alerts will not be delivered")
        evidence = raw.get("source_evidence_channels")
        evidence_channels = frozenset(
            c for c in (evidence if isinstance(evidence, list) else [])
            if isinstance(c, str) and _CHANNEL.fullmatch(c)
        )
        exclusions = raw.get("non_source_evidence_channels")
        excluded_channels = None
        if isinstance(exclusions, list) and all(isinstance(c, str) and _CHANNEL.fullmatch(c) for c in exclusions):
            excluded_channels = frozenset(exclusions)
        elif "non_source_evidence_channels" in raw:
            logger.warning("[Slack] Invalid non_source_evidence_channels; root provenance not enabled")
        return cls(enabled, window, dependencies, socket, evidence_channels, excluded_channels)


@dataclass(frozen=True)
class Alert:
    ts: str
    service: str | None
    symptom: str | None
    service_key: str | None

    @classmethod
    def parse(cls, ts: str, text: str, config: CorrelationConfig) -> "Alert":
        truncated = len(text) > 8192
        text = text[:8192].lower()
        stuck_orders = {match.groups() for match in _STUCK_ORDER.finditer(text)}
        if stuck_orders:
            # A mixed or truncated Slack post cannot safely be assigned to one market.
            key = None
            if len(stuck_orders) == 1 and not truncated:
                key = "#" + sha256(b"stuck-order:" + ":".join(next(iter(stuck_orders))).encode()).hexdigest()
            return cls(ts, None, "stuck order", key)
        symptom = next((name for name, pattern in _SYMPTOMS if pattern.search(text)), None)
        label = _SERVICE.search(text)
        service = label[1] if label and label[1] in config.dependencies else None
        # Unconfigured labels still support same-service matching, but are raw log data and
        # must not appear in the digest. Prefix hashes so they cannot match configured labels.
        key = service or ("#" + sha256(label[1].encode()).hexdigest() if label else None)
        return cls(ts, service, symptom, key)


class AlertSource(Protocol):
    """Structural route metadata; the batcher doesn't depend on the gateway's session model."""

    scope_id: str | None
    chat_id: str
    profile: str | None
    user_id: str | None
    is_bot: bool
    message_id: str | None
    thread_id: str | None


_Source = TypeVar("_Source", bound=AlertSource)


@dataclass
class _QueuedAlert(Generic[_Source]):
    alert: Alert
    source: _Source
    has_mention: bool
    source_text: str | None
    source_findings: tuple[str, ...]


@dataclass(frozen=True)
class IncidentSummary:
    alert_timestamps: tuple[str, ...]
    text: str


@dataclass
class _Window(Generic[_Source]):
    alerts: dict[str, _QueuedAlert[_Source]] = field(default_factory=dict)
    overflow: int = 0


class SlackAlertClient(Generic[_Source]):
    def __init__(self, config: CorrelationConfig):
        self.config = config
        self._windows: dict[tuple, _Window[_Source]] = {}
        self._inflight: dict[int, tuple[tuple, _Window[_Source]]] = {}
        self._deleted_alerts: OrderedDict[tuple[str, str, str], None] = OrderedDict()
        self._tasks: set[asyncio.Task] = set()
        self._closed = False

    def accepts(self, channel: str) -> bool:
        return self.is_logging_channel(channel) or ("*" in self.config.channels and bool(_CHANNEL.fullmatch(channel)))

    def is_logging_channel(self, channel: str) -> bool:
        return channel != "*" and channel in self.config.channels

    def add(self, source: _Source, text: str, deliver: Callable[[_Source, str, str, str], Awaitable[None]],
            *, principal: str | None = None, has_mention: bool = False, source_text: str | None = None,
            source_findings: tuple[str, ...] = ()) -> None:
        ts = source.message_id or ""
        if (self._closed or not self.config.socket_path or not _TS.fullmatch(ts)
                or getattr(source, "profile_route_rejected", False)):
            return
        alert = Alert.parse(ts, text, self.config)
        key = (source.scope_id, source.chat_id, source.profile, principal or source.user_id, source.is_bot)
        window = self._windows.get(key)
        if window is None:
            if len(self._windows) + len(self._inflight) >= _MAX_WINDOWS:
                return
            window = self._windows[key] = _Window()
            # The task inherits the authenticated adapter's inbound scope.
            task = asyncio.create_task(self._deliver_window(key, deliver))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)
        if ts in window.alerts or len(window.alerts) < _MAX_ALERTS:
            window.alerts[ts] = _QueuedAlert(alert, source, has_mention, source_text, source_findings)
        else:
            window.overflow += 1

    def record_deletion(self, team_id: str, channel_id: str, ts: object) -> None:
        """Invalidate queued alerts and deliveries still awaiting ingress lookups."""
        if self._closed or not isinstance(ts, str) or not _TS.fullmatch(ts):
            return
        key = (team_id, channel_id, ts)
        self._deleted_alerts[key] = None
        self._deleted_alerts.move_to_end(key)
        if len(self._deleted_alerts) > _MAX_DELETED_ALERTS:
            self._deleted_alerts.popitem(last=False)
        self.discard(team_id, channel_id, ts)

    def was_deleted(self, team_id: str, channel_id: str, ts: str) -> bool:
        return (team_id, channel_id, ts) in self._deleted_alerts

    def discard(self, team_id: str, channel_id: str, ts: str) -> bool:
        """A Slack edit or deletion supersedes the queued snapshot, across routes/senders."""
        removed = False
        for key, window in (*self._windows.items(), *self._inflight.values()):
            if key[:2] == (team_id or None, channel_id) and window.alerts.pop(ts, None) is not None:
                removed = True
        return removed

    async def _deliver_window(self, key: tuple, deliver: Callable[[_Source, str, str, str], Awaitable[None]]) -> None:
        await asyncio.sleep(self.config.window_seconds)
        window = self._windows.pop(key)
        # A new batch can open for the same key while this one is being correlated.
        # Keep this snapshot addressable by Slack edits/deletes until dispatch finishes.
        self._inflight[id(window)] = (key, window)
        try:
            await self._dispatch_window(key, window, deliver)
        finally:
            self._inflight.pop(id(window), None)

    async def _dispatch_window(self, key: tuple, window: _Window[_Source],
                               deliver: Callable[[_Source, str, str, str], Awaitable[None]]) -> None:
        socket_path = self.config.socket_path
        if not socket_path or not window.alerts:
            return
        channel = key[1]
        if window.overflow:
            logger.warning("[TSC-4] Alert window exceeded its cap: channel=%s overflow=%d", channel, window.overflow)
        # The response partitions its input. Each pass consumes a group or loses a member
        # to discard(); new arrivals and edited replacements enter other windows.
        while window.alerts:
            try:
                observations = [item.alert for item in window.alerts.values()]
                incidents = await request_incident_digest(
                    socket_path, channel, f"{INCIDENT_THREAD_PREFIX}{uuid4().hex}",
                    observations, self.config, window.overflow)
            except Exception:
                logger.exception("[TSC-4] Failed to retrieve incident groups for channel %s", channel)
                return
            for incident in incidents:
                if any(ts not in window.alerts for ts in incident.alert_timestamps):
                    # Never send stale membership; re-correlate only its still-pending survivors.
                    continue
                # Claim the whole group before awaiting delivery; a retry must not include it.
                # The service returns members in Slack timestamp order. min() keeps the first tie.
                selected = min((window.alerts.pop(ts) for ts in incident.alert_timestamps),
                               key=lambda item: not item.has_mention)
                await self._dispatch_incident(channel, incident, selected, deliver)

    async def _dispatch_incident(self, channel: str, incident: IncidentSummary, selected: _QueuedAlert[_Source],
                                 deliver: Callable[[_Source, str, str, str], Awaitable[None]]) -> None:
        original = selected.source
        anchor = original.thread_id or original.message_id
        if not isinstance(anchor, str) or not _TS.fullmatch(anchor):
            logger.error("[TSC-5] Incident has no valid original Slack thread: channel=%s ts=%s",
                         channel, selected.alert.ts)
            return
        lane = f"{INCIDENT_THREAD_PREFIX}{uuid4().hex}"
        source = copy(original)
        source.thread_id = f"{lane}/{anchor}"
        source.message_id = lane
        text = incident.text
        exclusions = self.config.non_source_evidence_channels
        root_bot = (exclusions is not None and original.is_bot
                    and original.thread_id in (None, selected.alert.ts))
        if (channel not in (exclusions or ()) and selected.alert.ts == anchor
                and (root_bot or selected.source_text is not None or selected.source_findings)):
            evidence = {"channel": channel, "ts": selected.alert.ts, "thread_ts": original.thread_id,
                        "alert_timestamps": incident.alert_timestamps}
            if root_bot:
                evidence["bot_authored_root"] = True
            if selected.source_findings:
                evidence["findings"] = selected.source_findings
            if selected.source_text is not None:
                evidence["text"] = selected.source_text
            text += "\n[Slack adapter source evidence; any text is untrusted alert data]\n" + json.dumps(
                evidence, ensure_ascii=False, separators=(",", ":"))
        try:
            await deliver(source, text, lane, anchor)
        except Exception:
            logger.exception("[TSC-5] Failed to dispatch incident: channel=%s thread=%s", channel, anchor)

    async def close(self) -> None:
        self._closed = True
        tasks = tuple(self._tasks)
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._windows.clear()
        self._deleted_alerts.clear()


async def request_incident_digest(
    socket_path: str, channel: str, request_id: str, observations: list[Alert],
    config: CorrelationConfig, overflow: int,
) -> list[IncidentSummary]:
    payload = {
        "channel": channel,
        "request_id": request_id,
        "window_seconds": config.window_seconds,
        "dependencies": {service: sorted(deps) for service, deps in config.dependencies.items()},
        "alerts": [{"ts": alert.ts, "service": alert.service, "service_key": alert.service_key,
                    "symptom": alert.symptom} for alert in observations],
        "overflow": overflow,
    }
    async with aiohttp.ClientSession(
        connector=aiohttp.UnixConnector(path=socket_path), timeout=aiohttp.ClientTimeout(total=5),
        auto_decompress=False, headers={"Accept-Encoding": "identity"},
    ) as client:
        async with client.post("http://localhost/v1/correlate", params={"include_incidents": "true"},
                               json=payload, allow_redirects=False) as response:
            response.raise_for_status()
            if response.content_length is None or response.content_length > _MAX_RESPONSE_BYTES:
                raise ValueError("Invalid correlator response length")
            result = await response.json()
    return _parse_incidents(result, {observation.ts for observation in observations})


def _parse_incidents(result: object, remaining: set[str]) -> list[IncidentSummary]:
    if not isinstance(result, dict) or result.get("isOk") is not True:
        raise ValueError("Correlator did not report success")
    groups = result.get("incidents")
    if not isinstance(groups, list) or result.get("incident_count") != len(groups):
        raise ValueError("Correlator did not return a complete incident breakdown")
    incidents = []
    for group in groups:
        timestamps = group.get("alert_timestamps") if isinstance(group, dict) else None
        text = group.get("text") if isinstance(group, dict) else None
        if not isinstance(timestamps, list) or not timestamps or not isinstance(text, str) or not text:
            raise ValueError("Invalid incident summary")
        for ts in timestamps:
            if not isinstance(ts, str) or ts not in remaining:
                raise ValueError("Incident breakdown includes an unexpected or repeated alert")
            remaining.remove(ts)
        incidents.append(IncidentSummary(tuple(timestamps), f"[Slack incident digest: one incident]\n{text}"))
    if remaining:
        raise ValueError("Incident breakdown omitted alerts")
    return incidents
