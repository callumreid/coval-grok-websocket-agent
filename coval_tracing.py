"""OpenTelemetry → Coval trace export utilities for the Grok WebSocket bridge.

Routes each span to Coval using the simulation_id baked into the span's
`coval.simulation_id` attribute. Unlike the LiveKit variant we cannot rely on a
single SIP-header-derived simulation_id per process — Fly.io serves concurrent
WebSocket sessions in one Python process, so each span carries its own sim_id
and the exporter routes per-span.

Multi-org key routing tries every configured COVAL_API_KEY_* until one accepts
the trace (mirroring livekit-voice-agent-grok/agent.py:127-389).

Public API:
  init_tracing(service_name) -> bool
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from typing import Optional, Sequence

import requests

logger = logging.getLogger(__name__)
from opentelemetry import trace as otel_trace
from opentelemetry.sdk.resources import SERVICE_NAME, Resource
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import (
    SimpleSpanProcessor,
    SpanExporter,
    SpanExportResult,
)

COVAL_TRACES_ENDPOINT = os.environ.get("COVAL_TRACES_ENDPOINT", "https://api.coval.dev/v1/traces")
COVAL_API_KEYS_JSON = os.environ.get("COVAL_API_KEYS_JSON", "")
COVAL_API_KEYS_FILE = os.environ.get("COVAL_API_KEYS_FILE", "")
COVAL_API_KEYS_REFRESH_SECONDS = max(
    float(os.environ.get("COVAL_API_KEYS_REFRESH_SECONDS", "30")), 0.0
)


def _span_to_otlp_json(span: ReadableSpan) -> dict:
    def attrs(attributes) -> list:
        if not attributes:
            return []
        result = []
        for k, v in attributes.items():
            if isinstance(v, bool):
                result.append({"key": k, "value": {"boolValue": v}})
            elif isinstance(v, int):
                result.append({"key": k, "value": {"intValue": v}})
            elif isinstance(v, float):
                result.append({"key": k, "value": {"doubleValue": v}})
            else:
                result.append({"key": k, "value": {"stringValue": str(v)}})
        return result

    def hex_id(id_int: int, length: int) -> str:
        return format(id_int, f"0{length * 2}x") if id_int else ""

    context = span.context
    span_dict = {
        "traceId": hex_id(context.trace_id, 16) if context else "",
        "spanId": hex_id(context.span_id, 8) if context else "",
        "parentSpanId": hex_id(span.parent.span_id, 8) if span.parent else "",
        "name": span.name,
        "kind": span.kind.value,
        "startTimeUnixNano": str(span.start_time) if span.start_time else "0",
        "endTimeUnixNano": str(span.end_time) if span.end_time else "0",
        "attributes": attrs(span.attributes),
        "status": {
            "code": span.status.status_code.value,
            "message": span.status.description or "",
        },
        "events": [],
        "links": [],
    }
    resource_attrs = attrs(span.resource.attributes) if span.resource else []
    return {
        "resourceSpans": [
            {
                "resource": {"attributes": resource_attrs},
                "scopeSpans": [
                    {
                        "scope": {
                            "name": span.instrumentation_scope.name
                            if span.instrumentation_scope
                            else ""
                        },
                        "spans": [span_dict],
                    }
                ],
            }
        ]
    }


class _ApiKeyStore:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._cached_items: list[tuple[str, str]] = []
        self._last_checked_at = 0.0
        self._file_mtime: Optional[float] = None

    def get_items(self) -> list[tuple[str, str]]:
        with self._lock:
            if COVAL_API_KEYS_FILE:
                self._refresh_from_file_if_needed()
                return list(self._cached_items)
            if not self._cached_items:
                self._cached_items = self._load_static_items()
            return list(self._cached_items)

    def _refresh_from_file_if_needed(self) -> None:
        now = time.time()
        if self._cached_items and now - self._last_checked_at < COVAL_API_KEYS_REFRESH_SECONDS:
            return
        self._last_checked_at = now
        try:
            stat = os.stat(COVAL_API_KEYS_FILE)
        except OSError as exc:
            if not self._cached_items:
                logger.info(f"[coval] unable to read COVAL_API_KEYS_FILE={COVAL_API_KEYS_FILE}: {exc}")
            return
        if self._file_mtime == stat.st_mtime and self._cached_items:
            return
        try:
            with open(COVAL_API_KEYS_FILE, "r", encoding="utf-8") as handle:
                parsed = json.load(handle)
        except (OSError, json.JSONDecodeError) as exc:
            logger.info(f"[coval] failed to parse COVAL_API_KEYS_FILE={COVAL_API_KEYS_FILE}: {exc}")
            return
        loaded = self._items_from_mapping(parsed)
        if loaded:
            self._cached_items = loaded
            self._file_mtime = stat.st_mtime
            logger.info(f"[coval] loaded {len(loaded)} API key(s) from {COVAL_API_KEYS_FILE}")

    def _load_static_items(self) -> list[tuple[str, str]]:
        if COVAL_API_KEYS_JSON:
            try:
                parsed = json.loads(COVAL_API_KEYS_JSON)
            except json.JSONDecodeError as exc:
                logger.info(f"[coval] failed to parse COVAL_API_KEYS_JSON: {exc}")
            else:
                loaded = self._items_from_mapping(parsed)
                if loaded:
                    return loaded
        env_items: list[tuple[str, str]] = []
        for env_name, raw_value in sorted(os.environ.items()):
            if not env_name.startswith("COVAL_API_KEY_") or env_name.startswith("COVAL_API_KEYS_"):
                continue
            value = raw_value.strip()
            suffix = env_name[len("COVAL_API_KEY_") :].strip()
            if not suffix or not value:
                continue
            env_items.append((suffix.lower().replace("_", "-"), value))
        if env_items:
            return env_items
        api_key = os.getenv("COVAL_API_KEY", "").strip()
        if api_key:
            return [("default", api_key)]
        return []

    def _items_from_mapping(self, mapping: object) -> list[tuple[str, str]]:
        if not isinstance(mapping, dict):
            logger.info("[coval] ignoring Coval key config because it is not a JSON object")
            return []
        items: list[tuple[str, str]] = []
        for raw_label, raw_value in mapping.items():
            label = str(raw_label).strip()
            value = str(raw_value).strip() if raw_value is not None else ""
            if not label or not value:
                continue
            items.append((label, value))
        return items


_api_key_store = _ApiKeyStore()


def _spans_to_otlp_json(spans: Sequence[ReadableSpan]) -> dict:
    resource_spans = []
    for span in spans:
        resource_spans.extend(_span_to_otlp_json(span)["resourceSpans"])
    return {"resourceSpans": resource_spans}


class _TraceKeyRouter:
    def __init__(self, endpoint: str, timeout: int):
        self._endpoint = endpoint
        self._timeout = timeout
        self._lock = threading.RLock()
        self._selected_label_by_simulation: dict[str, str] = {}

    def has_keys(self) -> bool:
        return bool(_api_key_store.get_items())

    def export(self, spans: Sequence[ReadableSpan], simulation_id: str) -> SpanExportResult:
        payload = _spans_to_otlp_json(spans)
        if not payload["resourceSpans"]:
            return SpanExportResult.SUCCESS
        return (
            SpanExportResult.SUCCESS
            if self._export_payload(payload, simulation_id)
            else SpanExportResult.FAILURE
        )

    def _export_payload(self, payload: dict, simulation_id: str) -> bool:
        items = _api_key_store.get_items()
        if not items:
            logger.info("[coval] no Coval trace API keys configured")
            return False
        configured = dict(items)
        cached_label = self._selected_label_by_simulation.get(simulation_id)
        if cached_label and cached_label in configured:
            success, outcome = self._post_payload(
                payload, simulation_id, cached_label, configured[cached_label]
            )
            if success:
                return True
            if outcome != "mismatch":
                return False
            with self._lock:
                self._selected_label_by_simulation.pop(simulation_id, None)
        for label, api_key in items:
            if label == cached_label:
                continue
            success, outcome = self._post_payload(payload, simulation_id, label, api_key)
            if success:
                with self._lock:
                    self._selected_label_by_simulation[simulation_id] = label
                logger.info(f"[coval] selected API key '{label}' for simulation_id={simulation_id}")
                return True
            if outcome == "mismatch":
                continue
            return False
        logger.info(f"[coval] no configured API key matched simulation_id={simulation_id}")
        return False

    def _post_payload(
        self, payload: dict, simulation_id: str, label: str, api_key: str
    ) -> tuple[bool, str]:
        try:
            resp = requests.post(
                self._endpoint,
                json=payload,
                headers={"x-api-key": api_key, "X-Simulation-Id": simulation_id},
                timeout=self._timeout,
            )
        except requests.RequestException as error:
            logger.info(f"[coval] trace export exception using key '{label}': {error}")
            return False, "retry"
        if resp.ok:
            return True, "success"
        if resp.status_code in (401, 403, 404):
            return False, "mismatch"
        if resp.status_code == 429 or resp.status_code >= 500:
            logger.info(f"[coval] retryable trace export failure {resp.status_code} using key '{label}'")
            return False, "retry"
        logger.info(f"[coval] trace export failed {resp.status_code} using key '{label}': {resp.text}")
        return False, "fatal"


SIMULATION_ID_ATTR = "coval.simulation_id"


class PerSpanCovalExporter(SpanExporter):
    """Routes each span to Coval using its `coval.simulation_id` attribute.

    Spans missing the attribute are dropped (with a one-line log) — the bridge
    is expected to set it before emitting any span.
    """

    def __init__(self, endpoint: str = COVAL_TRACES_ENDPOINT, timeout: int = 30):
        self._endpoint = endpoint
        self._timeout = timeout
        self._router = _TraceKeyRouter(endpoint=endpoint, timeout=timeout)

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        # Group spans by simulation_id since SimpleSpanProcessor batches single spans
        # but BatchSpanProcessor (if used later) can pass groups.
        by_sim: dict[str, list[ReadableSpan]] = {}
        for span in spans:
            sid = ""
            if span.attributes:
                raw = span.attributes.get(SIMULATION_ID_ATTR)
                if raw is not None:
                    sid = str(raw)
            if not sid:
                logger.info(f"[coval] dropping span '{span.name}' — no {SIMULATION_ID_ATTR} attribute")
                continue
            by_sim.setdefault(sid, []).append(span)
        if not by_sim:
            return SpanExportResult.SUCCESS
        ok = True
        for sid, group in by_sim.items():
            result = self._router.export(group, sid)
            if result != SpanExportResult.SUCCESS:
                ok = False
        return SpanExportResult.SUCCESS if ok else SpanExportResult.FAILURE

    def force_flush(self, timeout_millis: int = 30000) -> bool:
        return True

    def shutdown(self) -> None:
        pass


def init_tracing(service_name: str) -> bool:
    """Install a TracerProvider with the per-span Coval exporter.

    Idempotent. Returns True if tracing is enabled, False if no Coval API keys
    are configured.
    """
    if not _api_key_store.get_items():
        logger.info("[coval] no Coval trace API keys configured — tracing disabled")
        return False
    resource = Resource.create({SERVICE_NAME: service_name})
    provider = TracerProvider(resource=resource)
    provider.add_span_processor(SimpleSpanProcessor(PerSpanCovalExporter()))
    otel_trace.set_tracer_provider(provider)
    logger.info(f"[coval] tracing initialized for service={service_name}")
    return True
