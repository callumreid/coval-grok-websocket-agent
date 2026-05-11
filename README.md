# Coval Grok WebSocket Voice Agent

WebSocket bridge between Coval's `MODEL_TYPE_WEBSOCKET` simulator and xAI's
`grok-voice-think-fast-1.0` realtime model. The Coval simulator sends
PCM16/16 kHz audio in the `json_audio` envelope; the bridge proxies it to the
xAI realtime WebSocket and ships audio back. Per-turn OTel spans are emitted to
`https://api.coval.dev/v1/traces`.

This is the WebSocket counterpart to `livekit-voice-agent-grok/` (which uses the
same Grok model via LiveKit Cloud SIP).

## Stack

| Component | Provider |
|---|---|
| Realtime model | xAI Grok Voice Think-Fast (`grok-voice-think-fast-1.0`) |
| Voice | Ara |
| Audio format | PCM16 LE, 16 kHz, mono (Coval ⇄ bridge ⇄ xAI) |
| Server framework | FastAPI + uvicorn |
| Hosting | Fly.io (`coval-grok-websocket-agent`) |
| Tracing | OpenTelemetry → `https://api.coval.dev/v1/traces` |

## Protocol

Coval simulator connects to `wss://coval-grok-websocket-agent.fly.dev/ws` and:

1. Sends the first text frame as JSON containing `{"simulation_id": "<sim_output_id>"}`. The bridge will refuse the session if this frame is missing or malformed.
2. Streams audio as JSON frames:
   ```json
   {"action":"audio_message","payload":{},"audio_bytes":"<base64 PCM16 LE 16kHz mono>","sender":"USER"}
   ```
3. Receives the same envelope back with `"sender":"AI"` containing Grok's audio.

The bridge greets the caller automatically once xAI confirms the session.

## Configuration (env vars)

| Variable | Required | Default | Notes |
|---|---|---|---|
| `XAI_API_KEY` | yes | — | xAI key with realtime access |
| `GROK_MODEL` | no | `grok-voice-think-fast-1.0` | |
| `GROK_VOICE` | no | `Ara` | One of `Ara`, `Eve`, `Leo`, `Rex`, `Sal` |
| `GROK_AUDIO_SAMPLE_RATE_HZ` | no | `16000` | Matches Coval; do not change unless Coval is reconfigured |
| `COVAL_API_KEY` / `COVAL_API_KEY_<LABEL>` | for traces | — | Trace exporter routes to the first key whose org Coval accepts |
| `COVAL_TRACES_ENDPOINT` | no | `https://api.coval.dev/v1/traces` | |
| `PUBLIC_BASE_URL` | no | `https://coval-grok-websocket-agent.fly.dev` | Used by `/config` to render the recommended Coval metadata payload |

## Local run

```bash
uv venv && source .venv/bin/activate
uv pip install -r requirements.txt

export XAI_API_KEY=$(cat ~/coval/.xai_api_key)
export COVAL_API_KEY_CAL_DEMO=$(cat ~/coval/.coval_api_key)
uvicorn server:app --port 8080
```

In another terminal:

```bash
python smoke_client.py ws://127.0.0.1:8080/ws
# expect: "received N AI audio frames — smoke OK"
curl -sS http://127.0.0.1:8080/sessions | python3 -m json.tool
```

## Deploy

```bash
fly apps create coval-grok-websocket-agent  # first time only
fly secrets set XAI_API_KEY=$(cat ~/coval/.xai_api_key) \
                COVAL_API_KEY_CAL_DEMO=$(cat ~/coval/.coval_api_key)
fly deploy --ha=false

# verify
curl -sS https://coval-grok-websocket-agent.fly.dev/health | python3 -m json.tool
python smoke_client.py wss://coval-grok-websocket-agent.fly.dev/ws
```

## Coval cal-demo registration

`GET /config` returns the canonical payload. Minimal version:

```json
{
  "display_name": "Healing Hands (Grok WebSocket)",
  "model_type": "MODEL_TYPE_WEBSOCKET",
  "metadata": {
    "endpoint": "wss://coval-grok-websocket-agent.fly.dev/ws",
    "initialization_json": "{\"simulation_id\":\"{{simulation_id}}\"}",
    "send_sample_rate_hertz": 16000,
    "receive_sample_rate_hertz": 16000,
    "send_audio_template": "{\"action\":\"audio_message\",\"payload\":{},\"audio_bytes\":\"{{audio_data}}\",\"sender\":\"USER\"}",
    "message_type_path": "action",
    "audio_message_type_value": "audio_message",
    "audio_data_path": "audio_bytes",
    "audio_encoding": "pcm",
    "receive_audio_channels": 1,
    "websocket_compat_profile": "json_audio",
    "connection_mode": "direct"
  }
}
```

Coval substitutes `{{simulation_id}}` with the actual `simulation_output_id`
before forwarding to the bridge.

## Span schema

Each turn emits up to three spans, all tagged with `coval.simulation_id` so the
`PerSpanCovalExporter` routes them to the right org:

- `stt` — `stt.transcription`, `stt.confidence=0.95`, `stt.providerName=xai-grok-voice`
- `realtime` — `metrics.ttfb`, `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`, `gen_ai.system=xai`, `gen_ai.request.model`, `gen_ai.response.voice`, `llm.finish_reason`
- `llm` — same as `realtime`, kept for Coval's existing trace UI

`metrics.ttfb` is computed as `first_audio_chunk_ts - response_create_ts` per
xAI turn. Token counts come from `response.done.usage`.
