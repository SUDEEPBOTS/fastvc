# fastvc

Ultra-fast Telegram voice & video chat streaming engine for Python — combining a **thin direct `NTgCalls` + Pyrogram controller** (skipping PyTgCalls wrapper bloat) with a **Rust PyO3 accelerator** (`fastvc._core`).

## Why fastvc?

- **RAM-cached MTProto lookups:** caches `chat_id -> (channel_id, access_hash)` and `chat_id -> InputGroupCall`, auto-refreshing on `GROUPCALL_INVALID` / `CHANNEL_INVALID`.
- **Speculative `prejoin()`:** runs `create_call` + `phone.JoinGroupCall` + WebRTC DTLS concurrently with track resolution so join sees `0ms` handshake wait.
- **Background unmute:** dispatches `EditGroupCallParticipant` asynchronously instead of blocking first audio frame.
- **Zero-ffmpeg WebM/Opus path (Rust PyO3):** parallel HTTP Range pre-buffering + incremental WebM/Opus EBML demuxing directly from RAM into `NTgCalls.send_external_frame` off the Python GIL.
- **Safe `ffmpeg` Shell fallback:** automatic fallback for video, M4A/MP3, and seeks with NTgCalls-safe command formatting (no forbidden shell characters).

## Install

```bash
pip install maturin
maturin develop --release
```

Optional runtime extras:

```bash
pip install "fastvc[tg,fast]"
```

## Quick Start

```python
import asyncio
from pyrogram import Client
from fastvc import FastVC

app = Client("assistant", api_id=123, api_hash="...")
vc = FastVC(app)

async def play_track(chat_id: int, resolver):
    # Start MTProto + WebRTC DTLS prejoin concurrently with track resolution
    pj_task = asyncio.create_task(vc.prejoin(chat_id))
    stream_url = await resolver()

    # Begin parallel Range prefetching before prejoin finishes
    await vc.warm_stream(stream_url)
    await pj_task

    stats = await vc.join_and_play(chat_id, stream_url)
    print(stats)
```

## Development

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT
