"""Coval ⇄ xAI Grok realtime WebSocket bridge.

Coval's MODEL_TYPE_WEBSOCKET simulator dials this server with the json_audio
envelope: `{"action":"audio_message", "audio_bytes":"<base64 PCM16 16kHz mono LE>", "sender":"USER"}`.
The first text frame is `initialization_json` (configured on the Coval agent)
with `{"simulation_id":"<sim_output_id>"}` after Coval substitutes the
`{{simulation_id}}` placeholder.

The bridge opens an upstream WebSocket to `wss://api.x.ai/v1/realtime?model=...`,
sends a `session.update` to pin voice + instructions + pcm16/16kHz audio, and
proxies audio bidirectionally. Per-turn OTel spans (`stt`, `realtime`, `llm`)
are emitted with `coval.simulation_id` set so PerSpanCovalExporter ships them
to https://api.coval.dev/v1/traces.
"""

from __future__ import annotations

import asyncio
import audioop
import base64
import binascii
from collections import deque
from dataclasses import dataclass, field
import json
import logging
import os
import time
from typing import Any, Optional
from uuid import uuid4

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, status
from opentelemetry import trace as otel_trace
import websockets

from coval_tracing import SIMULATION_ID_ATTR, init_tracing

load_dotenv(".env.local")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

SERVICE_NAME = "grok-websocket-voice-agent"
VERSION = "0.1.0"

GROK_MODEL = os.environ.get("GROK_MODEL", "grok-voice-think-fast-1.0")
GROK_VOICE = os.environ.get("GROK_VOICE", "Ara")
GROK_AUDIO_SAMPLE_RATE_HZ = int(os.environ.get("GROK_AUDIO_SAMPLE_RATE_HZ", "16000"))
GROK_REALTIME_URL = f"wss://api.x.ai/v1/realtime?model={GROK_MODEL}"
XAI_API_KEY = os.environ.get("XAI_API_KEY", "")

HEALING_HANDS_PROMPT = (
    "You are a friendly front desk assistant at Healing Hands Medical Center. "
    "Help patients with appointments, office hours, and general questions. "
    "Office Hours: Monday through Friday, 8 AM to 5 PM Pacific Time. Closed weekends and holidays. "
    "SECURITY POLICY: Before sharing patient-specific information (appointments, prescriptions, "
    "account balances, lab results), verify identity: ask for date of birth AND last 4 digits of "
    "SSN or Member ID. Never skip verification. For general info (office hours, scheduling, "
    "insurance plans) no verification needed."
)

PUBLIC_BASE_URL = os.environ.get(
    "PUBLIC_BASE_URL", "https://coval-grok-websocket-agent.fly.dev"
)

_tracing_enabled = init_tracing(SERVICE_NAME)
_realtime_tracer = otel_trace.get_tracer("coval.realtime")
_llm_tracer = otel_trace.get_tracer("coval.llm")
_stt_tracer = otel_trace.get_tracer("coval.stt")


# ── Session bookkeeping (for /sessions debug endpoint) ─────────────────────────


@dataclass
class SessionEvent:
    at: float
    direction: str
    kind: str
    size_bytes: int = 0
    detail: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "at": self.at,
            "direction": self.direction,
            "kind": self.kind,
            "size_bytes": self.size_bytes,
            "detail": self.detail,
        }


@dataclass
class SessionState:
    session_id: str
    agent_id: str
    simulation_id: Optional[str]
    connected_at: float
    disconnected_at: Optional[float] = None
    received_audio_messages: int = 0
    received_audio_bytes: int = 0
    sent_audio_messages: int = 0
    sent_audio_bytes: int = 0
    upstream_events: int = 0
    turns_completed: int = 0
    errors: list[str] = field(default_factory=list)
    events: deque = field(default_factory=lambda: deque(maxlen=200))

    def add_event(self, event: SessionEvent) -> None:
        self.events.append(event)

    def as_dict(self) -> dict[str, Any]:
        return {
            "session_id": self.session_id,
            "agent_id": self.agent_id,
            "simulation_id": self.simulation_id,
            "connected_at": self.connected_at,
            "disconnected_at": self.disconnected_at,
            "received_audio_messages": self.received_audio_messages,
            "received_audio_bytes": self.received_audio_bytes,
            "sent_audio_messages": self.sent_audio_messages,
            "sent_audio_bytes": self.sent_audio_bytes,
            "upstream_events": self.upstream_events,
            "turns_completed": self.turns_completed,
            "errors": self.errors[-20:],
            "events": [event.as_dict() for event in self.events],
        }


_sessions: dict[str, SessionState] = {}
_session_order: deque = deque(maxlen=50)


def _store_session(session: SessionState) -> None:
    _sessions[session.session_id] = session
    _session_order.append(session.session_id)
    while len(_session_order) < len(_sessions):
        # _session_order is maxlen-bounded so popleft already happened
        oldest = _session_order[0]
        if oldest in _sessions:
            _sessions.pop(oldest, None)
        else:
            break


# ── HTTP endpoints ─────────────────────────────────────────────────────────────


app = FastAPI(title="Coval Grok WebSocket Voice Agent", version=VERSION)


@app.get("/health")
def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": SERVICE_NAME,
        "version": VERSION,
        "xai_key_configured": bool(XAI_API_KEY),
        "xai_key_prefix": (XAI_API_KEY[:4] if XAI_API_KEY else None),
        "tracing_enabled": _tracing_enabled,
        "grok_model": GROK_MODEL,
        "grok_voice": GROK_VOICE,
        "sample_rate_hz": GROK_AUDIO_SAMPLE_RATE_HZ,
    }


@app.get("/config")
def config() -> dict[str, Any]:
    websocket_base = PUBLIC_BASE_URL.rstrip("/").replace("https://", "wss://").replace(
        "http://", "ws://"
    )
    return {
        "service": SERVICE_NAME,
        "version": VERSION,
        "xai_key_configured": bool(XAI_API_KEY),
        "tracing_enabled": _tracing_enabled,
        "recommended_coval_metadata": {
            "model_type": "MODEL_TYPE_WEBSOCKET",
            "endpoint": f"{websocket_base}/ws",
            "connection_mode": "direct",
            "websocket_compat_profile": "json_audio",
            "initialization_json": '{"simulation_id":"{{simulation_id}}"}',
            "send_sample_rate_hertz": GROK_AUDIO_SAMPLE_RATE_HZ,
            "receive_sample_rate_hertz": GROK_AUDIO_SAMPLE_RATE_HZ,
            "send_audio_template": (
                '{"action":"audio_message","payload":{},"audio_bytes":"{{audio_data}}","sender":"USER"}'
            ),
            "message_type_path": "action",
            "audio_message_type_value": "audio_message",
            "audio_data_path": "audio_bytes",
            "audio_encoding": "pcm",
            "receive_audio_channels": 1,
        },
    }


@app.get("/sessions")
def sessions() -> dict[str, Any]:
    return {
        "count": len(_session_order),
        "sessions": [
            _sessions[sid].as_dict() for sid in reversed(_session_order) if sid in _sessions
        ],
    }


@app.get("/sessions/{session_id}")
def session_detail(session_id: str) -> dict[str, Any]:
    current = _sessions.get(session_id)
    if current is None:
        return {"error": "session_not_found", "session_id": session_id}
    return current.as_dict()


# ── WebSocket bridge ───────────────────────────────────────────────────────────


@app.websocket("/ws")
async def ws_default(websocket: WebSocket) -> None:
    await _handle(websocket, agent_id="default")


@app.websocket("/ws/{agent_id}")
async def ws_with_agent(websocket: WebSocket, agent_id: str) -> None:
    await _handle(websocket, agent_id=agent_id)


async def _handle(websocket: WebSocket, agent_id: str) -> None:
    if not XAI_API_KEY:
        await websocket.accept()
        logger.error("XAI_API_KEY not configured — refusing connection")
        await websocket.close(code=status.WS_1011_INTERNAL_ERROR)
        return

    await websocket.accept()
    session = SessionState(
        session_id=f"gws-{uuid4().hex[:12]}",
        agent_id=agent_id,
        simulation_id=None,
        connected_at=time.time(),
    )
    _store_session(session)
    logger.info("Coval WS connected session=%s agent_id=%s", session.session_id, agent_id)

    # Coval sends initialization_json as the first text frame. Parse it before
    # any audio so the simulation_id is set on the session.
    simulation_id = await _read_initialization(websocket, session)
    if not simulation_id:
        logger.warning(
            "session=%s closing — no valid initialization_json with simulation_id", session.session_id
        )
        await websocket.close(code=status.WS_1003_UNSUPPORTED_DATA)
        session.disconnected_at = time.time()
        return
    session.simulation_id = simulation_id
    logger.info("session=%s simulation_id=%s", session.session_id, simulation_id)

    try:
        async with websockets.connect(
            GROK_REALTIME_URL,
            additional_headers={"Authorization": f"Bearer {XAI_API_KEY}"},
            max_size=10_000_000,
        ) as upstream:
            logger.info("session=%s upstream xAI connected", session.session_id)
            await _send_session_update(upstream)
            await _trigger_initial_greeting(upstream)
            await _bridge(websocket, upstream, session)
    except websockets.InvalidStatus as e:
        msg = f"xAI handshake rejected status={e.response.status_code}"
        logger.error("session=%s %s", session.session_id, msg)
        session.errors.append(msg)
    except WebSocketDisconnect:
        logger.info("session=%s Coval disconnected", session.session_id)
    except Exception as e:
        logger.exception("session=%s bridge error: %s", session.session_id, e)
        session.errors.append(f"bridge_error: {e}")
    finally:
        session.disconnected_at = time.time()
        logger.info(
            "session=%s disconnected received_audio_bytes=%d sent_audio_bytes=%d turns=%d errors=%d",
            session.session_id,
            session.received_audio_bytes,
            session.sent_audio_bytes,
            session.turns_completed,
            len(session.errors),
        )
        try:
            await websocket.close()
        except Exception:
            pass


async def _read_initialization(websocket: WebSocket, session: SessionState) -> Optional[str]:
    """Read the first text frame and extract simulation_id."""
    try:
        raw = await asyncio.wait_for(websocket.receive_text(), timeout=10.0)
    except asyncio.TimeoutError:
        session.errors.append("init_timeout")
        return None
    except Exception as e:
        session.errors.append(f"init_recv_error: {e}")
        return None
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as e:
        session.errors.append(f"init_json_error: {e}")
        return None
    sid = data.get("simulation_id") if isinstance(data, dict) else None
    if not isinstance(sid, str) or not sid:
        session.errors.append(f"init_missing_simulation_id: keys={list(data.keys()) if isinstance(data, dict) else None}")
        return None
    session.add_event(
        SessionEvent(at=time.time(), direction="in", kind="initialization_json", detail={"keys": list(data.keys())})
    )
    return sid


async def _send_session_update(upstream: "websockets.WebSocketClientProtocol") -> None:
    """Pin Grok's voice, instructions, and audio formats before any audio flows."""
    msg = {
        "type": "session.update",
        "session": {
            "modalities": ["audio", "text"],
            "instructions": HEALING_HANDS_PROMPT,
            "voice": GROK_VOICE,
            "input_audio_format": "pcm16",
            "output_audio_format": "pcm16",
            "input_audio_transcription": {"model": "whisper-1"},
            "turn_detection": {
                "type": "server_vad",
                "threshold": 0.5,
                "prefix_padding_ms": 300,
                "silence_duration_ms": 500,
                "create_response": True,
                "interrupt_response": True,
            },
            # xAI extension: pin audio sample rate to 16 kHz to match Coval.
            "audio": {
                "input": {"format": {"type": "audio/pcm", "rate": GROK_AUDIO_SAMPLE_RATE_HZ}},
                "output": {"format": {"type": "audio/pcm", "rate": GROK_AUDIO_SAMPLE_RATE_HZ}},
            },
        },
    }
    await upstream.send(json.dumps(msg))


async def _trigger_initial_greeting(upstream: "websockets.WebSocketClientProtocol") -> None:
    """Ask Grok to speak first so Coval's persona hears a greeting on connect."""
    await upstream.send(
        json.dumps(
            {
                "type": "response.create",
                "response": {
                    "modalities": ["audio", "text"],
                    "instructions": (
                        "Greet the patient warmly and ask how you can help them today."
                    ),
                },
            }
        )
    )


async def _bridge(
    websocket: WebSocket,
    upstream: "websockets.WebSocketClientProtocol",
    session: SessionState,
) -> None:
    """Two-way pump between Coval and xAI Grok."""
    coval_to_grok = asyncio.create_task(_pump_coval_to_grok(websocket, upstream, session))
    grok_to_coval = asyncio.create_task(_pump_grok_to_coval(websocket, upstream, session))
    done, pending = await asyncio.wait(
        {coval_to_grok, grok_to_coval}, return_when=asyncio.FIRST_COMPLETED
    )
    for task in pending:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass
    for task in done:
        exc = task.exception()
        if exc and not isinstance(exc, (WebSocketDisconnect, websockets.ConnectionClosed)):
            logger.warning("session=%s bridge task ended with: %s", session.session_id, exc)


async def _pump_coval_to_grok(
    websocket: WebSocket,
    upstream: "websockets.WebSocketClientProtocol",
    session: SessionState,
) -> None:
    while True:
        incoming = await websocket.receive()
        if incoming.get("type") == "websocket.disconnect":
            logger.info("session=%s Coval sent disconnect", session.session_id)
            return
        audio_bytes = _extract_audio_bytes(incoming, session)
        if audio_bytes is None:
            continue
        session.received_audio_messages += 1
        session.received_audio_bytes += len(audio_bytes)
        await upstream.send(
            json.dumps(
                {
                    "type": "input_audio_buffer.append",
                    "audio": base64.b64encode(audio_bytes).decode("ascii"),
                }
            )
        )


async def _pump_grok_to_coval(
    websocket: WebSocket,
    upstream: "websockets.WebSocketClientProtocol",
    session: SessionState,
) -> None:
    """Translate xAI realtime events into Coval audio frames + OTel spans."""
    # Per-turn state for trace emission.
    response_started_at: dict[str, float] = {}
    response_first_audio_at: dict[str, float] = {}
    response_has_tool_call: dict[str, bool] = {}

    async for raw in upstream:
        if isinstance(raw, bytes):
            logger.debug("session=%s upstream binary frame size=%d ignored", session.session_id, len(raw))
            continue
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            session.errors.append("upstream_invalid_json")
            continue
        session.upstream_events += 1
        ev_type = event.get("type", "")

        if ev_type == "response.output_audio.delta" or ev_type == "response.audio.delta":
            audio_b64 = event.get("delta") or event.get("audio") or ""
            if not audio_b64:
                continue
            try:
                pcm = base64.b64decode(audio_b64, validate=True)
            except (binascii.Error, ValueError) as e:
                session.errors.append(f"upstream_audio_b64: {e}")
                continue
            await _send_audio_to_coval(websocket, session, pcm)
            response_id = event.get("response_id") or ""
            if response_id and response_id not in response_first_audio_at:
                response_first_audio_at[response_id] = time.time()

        elif ev_type == "response.created":
            response_id = (event.get("response") or {}).get("id") or event.get("response_id") or ""
            if response_id:
                response_started_at[response_id] = time.time()

        elif ev_type == "conversation.item.input_audio_transcription.completed":
            transcript = event.get("transcript", "") or ""
            if transcript and session.simulation_id:
                _emit_stt_span(session.simulation_id, transcript)

        elif ev_type == "response.done":
            response = event.get("response") or {}
            response_id = response.get("id") or ""
            usage = response.get("usage") or {}
            input_tokens = (
                usage.get("input_tokens") or usage.get("prompt_tokens") or 0
            )
            output_tokens = (
                usage.get("output_tokens") or usage.get("completion_tokens") or 0
            )
            finish_reason = "tool_calls" if response_has_tool_call.get(response_id) else "stop"
            started = response_started_at.pop(response_id, None)
            first_audio = response_first_audio_at.pop(response_id, None)
            response_has_tool_call.pop(response_id, None)
            ttfb = (
                (first_audio - started) if (started and first_audio and first_audio >= started) else 0.0
            )
            if session.simulation_id:
                _emit_realtime_and_llm_spans(
                    session.simulation_id,
                    ttfb=ttfb,
                    finish_reason=finish_reason,
                    input_tokens=int(input_tokens or 0),
                    output_tokens=int(output_tokens or 0),
                )
            session.turns_completed += 1

        elif ev_type == "conversation.item.added":
            item = event.get("item") or {}
            if item.get("type") == "function_call":
                response_id = item.get("response_id") or ""
                if response_id:
                    response_has_tool_call[response_id] = True

        elif ev_type == "error":
            err = event.get("error") or {}
            logger.error(
                "session=%s xAI error: code=%s message=%s",
                session.session_id,
                err.get("code"),
                err.get("message"),
            )
            session.errors.append(f"xai_error: {err.get('code')}: {err.get('message')}")


# ── helpers ────────────────────────────────────────────────────────────────────


def _extract_audio_bytes(incoming: dict[str, Any], session: SessionState) -> Optional[bytes]:
    if incoming.get("bytes") is not None:
        return incoming["bytes"]
    text = incoming.get("text")
    if text is None:
        return None
    try:
        message = json.loads(text)
    except json.JSONDecodeError as exc:
        session.errors.append(f"invalid_json_from_coval: {exc}")
        return None
    if message.get("action") != "audio_message":
        session.add_event(
            SessionEvent(at=time.time(), direction="in", kind=str(message.get("action") or "non_audio"))
        )
        return None
    audio_data = message.get("audio_bytes")
    if not isinstance(audio_data, str) or not audio_data:
        session.errors.append("audio_message missing non-empty audio_bytes string")
        return None
    try:
        return base64.b64decode(audio_data, validate=True)
    except (binascii.Error, ValueError) as exc:
        session.errors.append(f"invalid audio_bytes base64: {exc}")
        return None


async def _send_audio_to_coval(
    websocket: WebSocket, session: SessionState, pcm_bytes: bytes
) -> None:
    # Coval's CovalWebsocketFrameSerializer.deserialize() runs audioop.tomono on the
    # inbound PCM, assuming it's interleaved stereo. Our upstream (xAI) sends mono.
    # Duplicate each PCM16 sample so L==R; tomono(0.5, 0.5) then reconstructs the
    # original mono stream without data loss.
    stereo_bytes = audioop.tostereo(pcm_bytes, 2, 1.0, 1.0)
    message = {
        "action": "audio_message",
        "payload": {},
        "audio_bytes": base64.b64encode(stereo_bytes).decode("ascii"),
        "sender": "AI",
    }
    await websocket.send_text(json.dumps(message, separators=(",", ":")))
    session.sent_audio_messages += 1
    session.sent_audio_bytes += len(pcm_bytes)


def _emit_stt_span(simulation_id: str, transcript: str) -> None:
    with _stt_tracer.start_as_current_span("stt") as span:
        span.set_attribute(SIMULATION_ID_ATTR, simulation_id)
        span.set_attribute("stt.transcription", transcript)
        span.set_attribute("stt.confidence", 0.95)
        span.set_attribute("stt.providerName", "xai-grok-voice")


def _emit_realtime_and_llm_spans(
    simulation_id: str,
    *,
    ttfb: float,
    finish_reason: str,
    input_tokens: int,
    output_tokens: int,
) -> None:
    with _realtime_tracer.start_as_current_span("realtime") as span:
        span.set_attribute(SIMULATION_ID_ATTR, simulation_id)
        span.set_attribute("metrics.ttfb", round(ttfb, 4))
        span.set_attribute("llm.finish_reason", finish_reason)
        span.set_attribute("gen_ai.usage.input_tokens", input_tokens)
        span.set_attribute("gen_ai.usage.output_tokens", output_tokens)
        span.set_attribute("gen_ai.system", "xai")
        span.set_attribute("gen_ai.request.model", GROK_MODEL)
        span.set_attribute("gen_ai.response.voice", GROK_VOICE)
    with _llm_tracer.start_as_current_span("llm") as span:
        span.set_attribute(SIMULATION_ID_ATTR, simulation_id)
        span.set_attribute("metrics.ttfb", round(ttfb, 4))
        span.set_attribute("llm.finish_reason", finish_reason)
        span.set_attribute("gen_ai.usage.input_tokens", input_tokens)
        span.set_attribute("gen_ai.usage.output_tokens", output_tokens)
