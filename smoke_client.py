"""Direct WebSocket smoke client for the Grok bridge.

Connects to the bridge, sends an initialization_json frame with a sentinel
simulation_id, then a few seconds of PCM16 sine wave at 16 kHz wrapped in the
Coval audio_message envelope. Exits on the first audio_message frame from the
bridge with sender:"AI" (or on timeout / unexpected close).

Usage:
  python smoke_client.py ws://127.0.0.1:8080/ws
  python smoke_client.py wss://coval-grok-websocket-agent.fly.dev/ws
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import json
import math
import time

import websockets


SAMPLE_RATE_HZ = 16000
CHANNELS = 1


def _sine_pcm(duration_ms: int, freq_hz: float = 440.0) -> bytes:
    sample_count = int(SAMPLE_RATE_HZ * duration_ms / 1000)
    frames = bytearray()
    for index in range(sample_count):
        value = int(0.18 * 32767 * math.sin(2 * math.pi * freq_hz * index / SAMPLE_RATE_HZ))
        frames.extend(value.to_bytes(2, byteorder="little", signed=True))
    return bytes(frames)


def _audio_message(audio_bytes: bytes) -> str:
    return json.dumps(
        {
            "action": "audio_message",
            "payload": {},
            "audio_bytes": base64.b64encode(audio_bytes).decode("ascii"),
            "sender": "USER",
        },
        separators=(",", ":"),
    )


async def run(args: argparse.Namespace) -> None:
    print(f"connecting url={args.url} simulation_id={args.simulation_id}")
    async with websockets.connect(args.url, max_size=10_000_000) as websocket:
        init = json.dumps({"simulation_id": args.simulation_id})
        await websocket.send(init)
        print(f"sent initialization_json: {init}")

        # Stream ~3s of audio in 100ms chunks so xAI's server VAD triggers.
        chunk = _sine_pcm(duration_ms=100)
        chunks_to_send = 30
        for _ in range(chunks_to_send):
            await websocket.send(_audio_message(chunk))
        print(f"sent {chunks_to_send * 100} ms of pcm16 sine")

        deadline = time.monotonic() + args.timeout_seconds
        received_ai_audio = 0
        first_ai_at = None
        while time.monotonic() < deadline:
            try:
                msg = await asyncio.wait_for(
                    websocket.recv(), timeout=max(0.1, deadline - time.monotonic())
                )
            except asyncio.TimeoutError:
                break
            except websockets.ConnectionClosed as e:
                print(f"connection closed: code={e.code} reason={e.reason}")
                break
            try:
                parsed = json.loads(msg) if isinstance(msg, str) else None
            except json.JSONDecodeError:
                parsed = None
            if not parsed:
                continue
            if parsed.get("action") == "audio_message" and parsed.get("sender") == "AI":
                received_ai_audio += 1
                if first_ai_at is None:
                    first_ai_at = time.monotonic()
                    print(f"first AI audio frame at {first_ai_at - (deadline - args.timeout_seconds):.2f}s")
                if received_ai_audio >= args.ai_audio_count:
                    print(f"received {received_ai_audio} AI audio frames — smoke OK")
                    return
        if received_ai_audio:
            print(f"smoke partial — received {received_ai_audio} AI audio frames")
        else:
            print("smoke FAILED — no AI audio frames received")
            raise SystemExit(1)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("url", nargs="?", default="ws://127.0.0.1:8080/ws")
    parser.add_argument("--simulation-id", default="smoke-test-001")
    parser.add_argument("--timeout-seconds", type=float, default=15.0)
    parser.add_argument("--ai-audio-count", type=int, default=3)
    args = parser.parse_args()
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
