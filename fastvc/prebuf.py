"""Thin facade over the optional Rust PyO3 extension (`fastvc._core`).

When the compiled Rust wheel is installed, parallel HTTP Range prefetching and
incremental WebM/Opus demuxing run off the GIL inside Rust. Otherwise clean
pure-Python helpers remain available so imports and non-accelerated usage work.
"""

from __future__ import annotations

import asyncio
from typing import Any, Optional, Tuple

try:
    from . import _core  # type: ignore[attr-defined]

    HAS_RUST_CORE = True
except ImportError:
    _core = None
    HAS_RUST_CORE = False


def opus_packet_duration_us(packet: bytes) -> int:
    """Return the exact RFC 6716 duration of a single raw Opus packet in microseconds."""
    if HAS_RUST_CORE:
        return int(_core.opus_packet_duration_us(packet))
    return _opus_packet_duration_us_py(packet)


def _opus_packet_duration_us_py(packet: bytes) -> int:
    """Pure-Python RFC 6716 TOC duration decoder (mirrors `webm_opus.rs`)."""
    if not packet:
        return 20_000
    toc = packet[0]
    config = (toc >> 3) & 0x1F
    code = toc & 0x03

    if config <= 11:
        frame_us = (10_000, 20_000, 40_000, 60_000)[config % 4]
    elif config <= 15:
        frame_us = 10_000 if (config % 2 == 0) else 20_000
    else:
        frame_us = (2_500, 5_000, 10_000, 20_000)[config % 4]

    if code == 0:
        frames = 1
    elif code in (1, 2):
        frames = 2
    else:
        if len(packet) < 2:
            return 20_000
        frames = packet[1] & 0x3F
        if frames == 0:
            frames = 1
    return frame_us * frames


def demux_webm_opus_bytes(data: bytes) -> Tuple[int, list[Tuple[bytes, int]]]:
    """Demux an in-memory WebM/Opus buffer into `(channels, [(packet, dur_us), ...])`."""
    if not HAS_RUST_CORE:
        raise RuntimeError(
            "fastvc._core Rust extension is not built. Install a wheel or run `maturin develop --release`."
        )
    return _core.demux_webm_opus_bytes(data)


class OpusReaderHandle:
    """Async wrapper around Rust `OpusStream` running blocking reads off the event loop."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    @property
    def prebuf_url(self) -> str:
        return self._inner.prebuf_url

    @property
    def channels(self) -> int:
        return int(self._inner.channels)

    async def read_header(self) -> int:
        loop = asyncio.get_running_loop()
        return int(await loop.run_in_executor(None, self._inner.read_header))

    async def next_packet(self) -> Optional[Tuple[bytes, int]]:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self._inner.next_packet)

    async def close(self) -> None:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._inner.close)


class PrebufBridge:
    """Manages Rust parallel Range pre-buffering when `fastvc._core` is available."""

    def __init__(self) -> None:
        self._engine = _core.PrebufEngine() if HAS_RUST_CORE else None

    @property
    def enabled(self) -> bool:
        return self._engine is not None

    async def ensure_started(self) -> Optional[int]:
        if self._engine is None:
            return None
        loop = asyncio.get_running_loop()
        return int(await loop.run_in_executor(None, self._engine.ensure_started))

    async def start_stream(
        self, primary_url: str, fallback_url: Optional[str] = None
    ) -> Optional[str]:
        if self._engine is None:
            return None
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            None, self._engine.start_stream, primary_url, fallback_url
        )

    def open_opus_reader(self, prebuf_url: str) -> Optional[OpusReaderHandle]:
        if self._engine is None:
            return None
        return OpusReaderHandle(self._engine.open_opus_reader(prebuf_url))

    async def open_opus_stream(
        self, primary_url: str, fallback_url: Optional[str] = None
    ) -> Optional[OpusReaderHandle]:
        if self._engine is None:
            return None
        loop = asyncio.get_running_loop()
        stream = await loop.run_in_executor(
            None, self._engine.open_opus_stream, primary_url, fallback_url
        )
        return OpusReaderHandle(stream)
