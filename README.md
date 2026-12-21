# fastvc

[![PyPI](https://img.shields.io/pypi/v/fastvc?color=blue)](https://pypi.org/project/fastvc/)
[![Build & Test](https://github.com/SUDEEPBOTS/fastvc/actions/workflows/wheels.yml/badge.svg)](https://github.com/SUDEEPBOTS/fastvc/actions/workflows/wheels.yml)
[![Python](https://img.shields.io/pypi/pyversions/fastvc)](https://pypi.org/project/fastvc/)
[![Rust](https://img.shields.io/badge/core-Rust%20PyO3-orange)](https://github.com/SUDEEPBOTS/fastvc)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

Ultra-fast Telegram voice & video chat streaming engine for Python — combining a **thin direct `NTgCalls` + Pyrogram controller** (skipping PyTgCalls wrapper overhead) with a **Rust PyO3 accelerator** (`fastvc._core`).

## Features

- **RAM-cached MTProto lookups:** caches `chat_id -> (channel_id, access_hash)` and `chat_id -> InputGroupCall`, auto-refreshing on stale-call errors.
- **Speculative `prejoin()`:** runs `create_call` + `phone.JoinGroupCall` + WebRTC DTLS concurrently with track resolution so join sees `0ms` handshake wait.
- **Background unmute:** dispatches `EditGroupCallParticipant` asynchronously instead of blocking the first audio frame.
- **Zero-ffmpeg WebM/Opus path (Rust PyO3):** parallel HTTP Range pre-buffering + incremental WebM/Opus EBML demuxing directly from RAM into `NTgCalls.send_external_frame` off the Python GIL.
- **Safe `ffmpeg` Shell fallback:** automatic fallback for video, M4A/MP3, and seeks with NTgCalls-safe command formatting (no forbidden shell characters).
- **Prebuilt `abi3` wheels:** Linux (`manylinux_2_28_x86_64`), macOS (`arm64`), and Windows (`amd64`) for Python `3.9–3.14`.

## Install

```bash
pip install "fastvc[tg,fast]"
```

Verify Rust acceleration is active:

```bash
python -c "import fastvc; print(fastvc.check_fastvc_status())"
```

## Compatibility

`fastvc` talks **directly to `ntgcalls`** and does **not** depend on `py-tgcalls`:

| Stack | Compatible | Notes |
| :--- | :---: | :--- |
| Pyrogram / Pyrofork / Kurigram + `ntgcalls>=2.0` | ✅ | Recommended direct mode |
| Bots using `py-tgcalls 2.x` (`ntgcalls>=2.0`) | ✅ | Works cleanly alongside it |
| Legacy `py-tgcalls 0.9.x` / `ntgcalls<2.0` | ⚠️ | Upgrade to `ntgcalls>=2.0` (startup check warns automatically) |

## Quick Start

```python
import asyncio
from pyrogram import Client
from fastvc import FastVC

app = Client("assistant", api_id=123456, api_hash="...")
vc = FastVC(app)

async def play_track(chat_id: int, resolver):
    prejoin_task = asyncio.create_task(vc.prejoin(chat_id))
    stream_url = await resolver()

    await vc.warm_stream(stream_url)
    await prejoin_task

    stats = await vc.join_and_play(chat_id, stream_url)
    print(stats)
```

### Velox API Helper

```python
from fastvc import VeloxClient

client = VeloxClient(api_key="YOUR_KEY", country="SG")
data = client.resolve("kesariya")
```

On startup, `VeloxClient` automatically checks whether `fastvc` acceleration is installed and logs a warning with the exact install command (`pip install "fastvc[tg,fast]"`) if it is missing.

## Development

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT — © 2026 [SUDEEPBOTS](https://github.com/SUDEEPBOTS/fastvc)
