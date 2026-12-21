"""Direct ultra-fast Telegram Voice & Video Chat engine built directly on NTgCalls + Pyrogram.

Eliminates PyTgCalls wrapper bloat, `ffprobe` probing, and redundant MTProto RPCs by:
- Caching `chat_id -> (channel_id, access_hash)` and `chat_id -> InputGroupCall` in RAM
  (auto-invalidating and retrying on stale-call errors).
- Offering speculative `prejoin(chat_id)` to run `create_call` + `JoinGroupCall` + DTLS
  concurrently with API track resolution.
- Offering `warm_stream(primary_url)` to start Rust parallel Range prefetching the instant
  a track URL resolves.
- Streaming raw WebM/Opus frames directly from Rust (`fastvc._core`) into
  `NTgCalls.send_external_frame` (zero `ffmpeg` / zero `ffprobe`).
- Falling back cleanly to safe `ffmpeg` Shell streams for video, non-Opus formats, or seeks.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shlex
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, Optional, Tuple

from .compat import log_startup_banner
from .prebuf import OpusReaderHandle, PrebufBridge

log = logging.getLogger("fastvc")

TELEGRAM_CHANNEL_PREFIX = 1_000_000_000_000
CONNECT_TIMEOUT_SECS = 12.0
PREJOIN_TTL_SECS = 20.0
WARM_PREBUF_TTL_SECS = 15.0
DRAIN_AFTER_EOF_SECS = 0.28
SHELL_RECONNECT = (
    "-reconnect 1 -reconnect_at_eof 1 -reconnect_streamed 1 -reconnect_delay_max 2"
)


def ntg_chat_id(chat_id: int) -> int:
    """Convert a Bot API `-100...` chat ID into NTgCalls' normalized integer ID."""
    if chat_id < 0:
        abs_id = abs(chat_id)
        if abs_id > TELEGRAM_CHANNEL_PREFIX:
            return abs_id - TELEGRAM_CHANNEL_PREFIX
        return abs_id
    return chat_id


def raw_channel_id(chat_id: int) -> Optional[int]:
    """Extract the raw MTProto channel ID for supergroups/channels, else `None`."""
    if chat_id < -TELEGRAM_CHANNEL_PREFIX:
        return abs(chat_id) - TELEGRAM_CHANNEL_PREFIX
    return None


def is_stale_call_error(msg: str) -> bool:
    upper = msg.upper()
    return (
        "GROUPCALL_INVALID" in upper
        or "GROUPCALL_FORBIDDEN" in upper
        or "CHANNEL_INVALID" in upper
        or "NO_ACTIVE_CALL" in upper
    )


def is_duplicate_connection_error(msg: str) -> bool:
    lower = msg.lower()
    return (
        "already" in lower
        or "exists" in lower
        or "more than once" in lower
        or "initialized" in lower
        or "connectionerror" in lower
    )


def _is_opus_url(source: str) -> bool:
    low = source.lower()
    return (
        "itag=251" in low
        or "itag=250" in low
        or "itag=249" in low
        or "audio%2fwebm" in low
        or low.endswith(".opus")
        or low.endswith(".ogg")
        or low.endswith(".webm")
    )


def build_shell_command(
    source: str,
    *,
    is_video: bool = False,
    offset_secs: int = 0,
) -> Tuple[str, Optional[str], str]:
    """Build NTgCalls-safe ffmpeg shell command(s) without forbidden shell characters.

    Returns `(audio_cmd, video_cmd_or_none, audio_format_name)`.
    Note: avoid `(`, `)`, `&`, `|`, `;`, `<`, `>`, `{`, `}` inside commands because
    NTgCalls' shell validator rejects them.
    """
    is_local = os.path.exists(source)
    ss_flag = f"-ss {offset_secs} " if offset_secs > 0 else ""
    if is_local or source.startswith("http://127.0.0.1:"):
        net_flags = ""
    else:
        net_flags = (
            f"{SHELL_RECONNECT} -probesize 32768 -analyzeduration 0 -fflags +nobuffer "
        )
    quoted = shlex.quote(source)

    if not is_video and _is_opus_url(source):
        audio_fmt = "ogg"
        audio_cmd = (
            f"ffmpeg -v error {ss_flag}{net_flags}-i {quoted} -vn -c:a copy -f ogg pipe:1"
        )
    else:
        audio_fmt = "pcm"
        audio_cmd = (
            f"ffmpeg -v error {ss_flag}{net_flags}-i {quoted} "
            f"-vn -f s16le -ar 48000 -ac 2 pipe:1"
        )

    video_cmd: Optional[str] = None
    if is_video:
        video_cmd = (
            f"ffmpeg -v error {ss_flag}{net_flags}-i {quoted} "
            f"-an -f rawvideo -pix_fmt yuv420p "
            f"-vf scale=1280:720:force_original_aspect_ratio=decrease,"
            f"pad=1280:720:-1:-1:color=black,fps=30 pipe:1"
        )
    return audio_cmd, video_cmd, audio_fmt


@dataclass
class PrejoinTimings:
    call_ms: float
    join_rpc_ms: float
    dtls_ms: float
    total_ms: float


@dataclass
class TimingStats:
    prejoined: bool
    call_ms: float
    join_rpc_ms: float
    dtls_ms: float
    media_wait_ms: float
    used_external_opus: bool


class _StreamControl:
    __slots__ = ("cancelled", "paused", "resume_event", "task")

    def __init__(self) -> None:
        self.cancelled = False
        self.paused = False
        self.resume_event = asyncio.Event()
        self.resume_event.set()
        self.task: Optional[asyncio.Task[None]] = None

    def set_paused(self, paused: bool) -> None:
        self.paused = paused
        if paused:
            self.resume_event.clear()
        else:
            self.resume_event.set()

    def cancel(self) -> None:
        self.cancelled = True
        self.resume_event.set()
        if self.task is not None and not self.task.done():
            self.task.cancel()


class FastVC:
    """Direct low-latency Telegram Voice & Video Chat engine over `ntgcalls` + Pyrogram."""

    def __init__(
        self,
        client: Any,
        *,
        ntg: Any = None,
        prebuf: Optional[PrebufBridge] = None,
        on_stream_end: Optional[Callable[[int, bool], Awaitable[None]]] = None,
        on_disconnect: Optional[Callable[[int], Awaitable[None]]] = None,
    ) -> None:
        self.client = client
        self.prebuf = prebuf if prebuf is not None else PrebufBridge()
        self._on_stream_end = on_stream_end
        self._on_disconnect = on_disconnect

        if ntg is None:
            import ntgcalls  # type: ignore[import-not-found]

            self._ntg_mod = ntgcalls
            self.ntg = ntgcalls.NTgCalls()
        else:
            try:
                import ntgcalls  # type: ignore[import-not-found]

                self._ntg_mod = ntgcalls
            except ImportError:
                self._ntg_mod = None
            self.ntg = ntg

        # RAM caches eliminating redundant MTProto RPCs on warm chats
        self.channel_cache: Dict[int, Tuple[int, int]] = {}
        self.call_cache: Dict[int, Any] = {}
        self.active_calls: Dict[int, Any] = {}

        self._ntg_to_chat: Dict[int, int] = {}
        self._pending_connects: Dict[int, asyncio.Future[None]] = {}
        self._streams: Dict[int, _StreamControl] = {}
        self._prejoined: Dict[int, Tuple[float, bool]] = {}
        self._warmed_prebuf: Dict[str, Tuple[float, str]] = {}
        self._chat_locks: Dict[int, asyncio.Lock] = {}
        self._bg_tasks: set[asyncio.Task[None]] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None

        self._register_callbacks()
        log_startup_banner(log)

    def _spawn_bg(self, coro: Awaitable[Any]) -> None:
        task = asyncio.create_task(coro)  # type: ignore[arg-type]
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    def _chat_lock(self, chat_id: int) -> asyncio.Lock:
        lock = self._chat_locks.get(chat_id)
        if lock is None:
            lock = asyncio.Lock()
            self._chat_locks[chat_id] = lock
        return lock

    def _register_callbacks(self) -> None:
        def _handle_conn(ntg_id: int, state_info: Any) -> None:
            state = getattr(state_info, "state", state_info)
            name = getattr(state, "name", str(state)).upper()
            waiter = self._pending_connects.get(ntg_id)
            loop = self._loop

            def _resolve_waiter(exc: Optional[Exception] = None) -> None:
                fut = self._pending_connects.pop(ntg_id, None)
                if fut is None or fut.done():
                    return
                if exc is None:
                    fut.set_result(None)
                else:
                    fut.set_exception(exc)

            if "CONNECTED" in name:
                if loop and not loop.is_closed():
                    loop.call_soon_threadsafe(_resolve_waiter, None)
                else:
                    _resolve_waiter(None)
            elif any(k in name for k in ("FAILED", "TIMEOUT", "CLOSED")):
                err = RuntimeError(f"WebRTC {name}")
                chat_id = self._ntg_to_chat.get(ntg_id)
                if loop and not loop.is_closed():
                    loop.call_soon_threadsafe(_resolve_waiter, err)
                    if chat_id is not None and self._on_disconnect is not None:
                        loop.call_soon_threadsafe(
                            self._spawn_bg, self._on_disconnect(chat_id)
                        )
                else:
                    _resolve_waiter(err)

        def _handle_end(ntg_id: int, stream_type: Any, _device: Any = None) -> None:
            chat_id = self._ntg_to_chat.get(ntg_id)
            if chat_id is None or self._on_stream_end is None:
                return
            is_video = "VIDEO" in str(stream_type).upper()
            loop = self._loop
            if loop and not loop.is_closed():
                loop.call_soon_threadsafe(
                    self._spawn_bg, self._on_stream_end(chat_id, is_video)
                )

        if hasattr(self.ntg, "on_connection_change"):
            self.ntg.on_connection_change(_handle_conn)
        if hasattr(self.ntg, "on_stream_end"):
            self.ntg.on_stream_end(_handle_end)

    def invalidate_chat_cache(self, chat_id: int) -> None:
        self.call_cache.pop(chat_id, None)
        self.channel_cache.pop(chat_id, None)
        self.active_calls.pop(chat_id, None)

    def _cancel_stream(self, chat_id: int) -> None:
        ctrl = self._streams.pop(chat_id, None)
        if ctrl is not None:
            ctrl.cancel()

    async def warm_stream(
        self,
        primary_url: str,
        fallback_url: Optional[str] = None,
        *,
        is_video: bool = False,
    ) -> Optional[str]:
        """Start Rust parallel Range prefetching before VC join completes."""
        _ = is_video
        if not (primary_url.startswith("http://") or primary_url.startswith("https://")):
            return None
        if not self.prebuf.enabled:
            return None
        now = time.monotonic()
        expired = [k for k, (ts, _) in self._warmed_prebuf.items() if now - ts >= WARM_PREBUF_TTL_SECS]
        for k in expired:
            self._warmed_prebuf.pop(k, None)
        existing = self._warmed_prebuf.get(primary_url)
        if existing is not None:
            return existing[1]
        url = await self.prebuf.start_stream(primary_url, fallback_url)
        if url:
            self._warmed_prebuf[primary_url] = (now, url)
        return url

    def _take_warm_stream(self, primary_url: str) -> Optional[str]:
        item = self._warmed_prebuf.pop(primary_url, None)
        if item is None:
            return None
        ts, url = item
        if time.monotonic() - ts < WARM_PREBUF_TTL_SECS:
            return url
        return None

    async def prejoin(self, chat_id: int, *, is_video: bool = False) -> PrejoinTimings:
        """Speculatively connect WebRTC DTLS concurrently with track resolution."""
        self._loop = asyncio.get_running_loop()
        async with self._chat_lock(chat_id):
            pj = self._prejoined.get(chat_id)
            if pj is not None:
                ts, prev_video = pj
                if (
                    prev_video == is_video
                    and (time.monotonic() - ts) < PREJOIN_TTL_SECS
                    and chat_id in self.active_calls
                ):
                    return PrejoinTimings(0.0, 0.0, 0.0, 0.0)
                await self._cleanup_local_ntg(chat_id)
            elif chat_id in self.active_calls:
                # Active call already live — never clobber it!
                return PrejoinTimings(0.0, 0.0, 0.0, 0.0)

            t0 = time.perf_counter()
            _, call_ms, join_rpc_ms, dtls_ms = await self._connect_call_internal(
                chat_id, is_video
            )
            total_ms = (time.perf_counter() - t0) * 1000.0
            self._prejoined[chat_id] = (time.monotonic(), is_video)
            log.info(
                "FASTVC PREJOIN chat=%s call_ms=%.1f join_rpc_ms=%.1f dtls_ms=%.1f total_ms=%.1f",
                chat_id,
                call_ms,
                join_rpc_ms,
                dtls_ms,
                total_ms,
            )
            return PrejoinTimings(call_ms, join_rpc_ms, dtls_ms, total_ms)

    async def abort_prejoin(self, chat_id: int) -> None:
        if self._prejoined.pop(chat_id, None) is not None:
            await self.leave(chat_id)

    async def join_and_play(
        self,
        chat_id: int,
        source: str,
        *,
        fallback_url: Optional[str] = None,
        is_video: bool = False,
        offset_secs: int = 0,
    ) -> TimingStats:
        """Join (or reuse a speculative `prejoin`) and start streaming immediately."""
        self._loop = asyncio.get_running_loop()
        prep_task = asyncio.create_task(
            self._prepare_media(source, fallback_url, is_video, offset_secs)
        )

        async with self._chat_lock(chat_id):
            pj = self._prejoined.pop(chat_id, None)
            reusable = (
                pj is not None
                and pj[1] == is_video
                and (time.monotonic() - pj[0]) < PREJOIN_TTL_SECS
                and chat_id in self.active_calls
            )
            if reusable:
                call_ms = join_rpc_ms = dtls_ms = 0.0
            else:
                try:
                    _, call_ms, join_rpc_ms, dtls_ms = await self._connect_call_internal(
                        chat_id, is_video
                    )
                except Exception:
                    prep_task.cancel()
                    raise

            t_media = time.perf_counter()
            prepared = await prep_task
            try:
                used_external = await self._start_prepared_media(
                    chat_id, ntg_chat_id(chat_id), prepared
                )
            except Exception:
                await self._cleanup_local_ntg(chat_id)
                raise
            media_wait_ms = (time.perf_counter() - t_media) * 1000.0
            stats = TimingStats(
                prejoined=reusable,
                call_ms=call_ms,
                join_rpc_ms=join_rpc_ms,
                dtls_ms=dtls_ms,
                media_wait_ms=media_wait_ms,
                used_external_opus=used_external,
            )
            log.info(
                "FASTVC TIMING chat=%s prejoined=%s ext_opus=%s call_ms=%.1f join_rpc_ms=%.1f dtls_ms=%.1f media_wait_ms=%.1f",
                chat_id,
                reusable,
                used_external,
                call_ms,
                join_rpc_ms,
                dtls_ms,
                media_wait_ms,
            )
            return stats

    async def change_stream(
        self,
        chat_id: int,
        source: str,
        *,
        fallback_url: Optional[str] = None,
        is_video: bool = False,
        offset_secs: int = 0,
    ) -> bool:
        """Hot-swap the playing stream on an already-joined call."""
        self._loop = asyncio.get_running_loop()
        ntg_id = ntg_chat_id(chat_id)
        self._ntg_to_chat[ntg_id] = chat_id
        self._cancel_stream(chat_id)
        prepared = await self._prepare_media(source, fallback_url, is_video, offset_secs)
        return await self._start_prepared_media(chat_id, ntg_id, prepared)

    async def pause(self, chat_id: int) -> None:
        ctrl = self._streams.get(chat_id)
        if ctrl is not None:
            ctrl.set_paused(True)
        await self.ntg.pause(ntg_chat_id(chat_id))

    async def resume(self, chat_id: int) -> None:
        ctrl = self._streams.get(chat_id)
        if ctrl is not None:
            ctrl.set_paused(False)
        await self.ntg.resume(ntg_chat_id(chat_id))

    async def mute(self, chat_id: int, muted: bool) -> None:
        ntg_id = ntg_chat_id(chat_id)
        if muted:
            await self.ntg.mute(ntg_id)
        else:
            await self.ntg.unmute(ntg_id)
        call = self.active_calls.get(chat_id)
        if call is not None:
            self._spawn_bg(self._edit_self_muted(call, muted, True))

    async def leave(self, chat_id: int) -> None:
        call = await self._cleanup_local_ntg(chat_id)
        if call is not None:
            await self._leave_group_call(call)

    async def participant_count(self, chat_id: int) -> Optional[int]:
        call = self.active_calls.get(chat_id) or self.call_cache.get(chat_id)
        if call is None:
            return None
        try:
            return await self._get_group_participants(call)
        except Exception as exc:
            if is_stale_call_error(str(exc)):
                self.invalidate_chat_cache(chat_id)
            return None

    async def _cleanup_local_ntg(self, chat_id: int) -> Any:
        self._prejoined.pop(chat_id, None)
        self._cancel_stream(chat_id)
        try:
            await self.ntg.stop(ntg_chat_id(chat_id))
        except Exception:
            pass
        return self.active_calls.pop(chat_id, None)

    async def _create_call_clean(self, ntg_id: int) -> str:
        try:
            return await self.ntg.create_call(ntg_id)
        except Exception as exc:
            if is_duplicate_connection_error(str(exc)):
                try:
                    await self.ntg.stop(ntg_id)
                except Exception:
                    pass
                return await self.ntg.create_call(ntg_id)
            raise

    async def _connect_call_internal(
        self, chat_id: int, is_video: bool
    ) -> Tuple[Any, float, float, float]:
        t_start = time.perf_counter()
        ntg_id = ntg_chat_id(chat_id)
        self._ntg_to_chat[ntg_id] = chat_id
        self._cancel_stream(chat_id)

        call, params = await asyncio.gather(
            self._resolve_call_cached(chat_id),
            self._create_call_clean(ntg_id),
        )
        call_ms = (time.perf_counter() - t_start) * 1000.0

        t_join = time.perf_counter()
        try:
            transport_json = await self._join_group_call(call, params, is_video)
        except Exception as exc:
            if is_stale_call_error(str(exc)):
                self.invalidate_chat_cache(chat_id)
                try:
                    call = await self._resolve_call_cached(chat_id)
                    transport_json = await self._join_group_call(call, params, is_video)
                except Exception:
                    await self._safe_stop(ntg_id)
                    raise
            else:
                await self._safe_stop(ntg_id)
                raise
        join_rpc_ms = (time.perf_counter() - t_join) * 1000.0

        t_dtls = time.perf_counter()
        loop = asyncio.get_running_loop()
        waiter: asyncio.Future[None] = loop.create_future()
        self._pending_connects[ntg_id] = waiter
        try:
            await self.ntg.connect(ntg_id, transport_json, False)
            await asyncio.wait_for(waiter, timeout=CONNECT_TIMEOUT_SECS)
        except Exception:
            self._pending_connects.pop(ntg_id, None)
            await self._safe_stop(ntg_id)
            raise
        dtls_ms = (time.perf_counter() - t_dtls) * 1000.0

        self.active_calls[chat_id] = call
        self.call_cache[chat_id] = call

        # Background unmute saves 30-80ms before first audio frame!
        self._spawn_bg(self._edit_self_muted(call, False, not is_video))
        return call, call_ms, join_rpc_ms, dtls_ms

    async def _safe_stop(self, ntg_id: int) -> None:
        try:
            await self.ntg.stop(ntg_id)
        except Exception:
            pass

    async def _prepare_media(
        self,
        source: str,
        fallback_url: Optional[str],
        is_video: bool,
        offset_secs: int,
    ) -> Tuple[str, Any]:
        is_http = source.startswith("http://") or source.startswith("https://")
        play_src = source
        if is_http and self.prebuf.enabled:
            warm = self._take_warm_stream(source)
            if warm:
                play_src = warm
            else:
                started = await self.prebuf.start_stream(source, fallback_url)
                if started:
                    play_src = started

        # Prefer pure-Rust WebM/Opus external injection (zero ffmpeg/ffprobe!)
        if not is_video and offset_secs == 0 and play_src.startswith("http://127.0.0.1:"):
            reader = self.prebuf.open_opus_reader(play_src)
            if reader is not None:
                try:
                    channels = await reader.read_header()
                    return "external_opus", (reader, channels)
                except ValueError:
                    await reader.close()
                except Exception as exc:
                    log.debug("External Opus demux failed, falling back to ffmpeg: %s", exc)
                    await reader.close()

        audio_cmd, video_cmd, audio_fmt = build_shell_command(
            play_src, is_video=is_video, offset_secs=offset_secs
        )
        return "shell", (audio_cmd, video_cmd, audio_fmt, is_video)

    async def _start_prepared_media(
        self, chat_id: int, ntg_id: int, prepared: Tuple[str, Any]
    ) -> bool:
        kind, payload = prepared
        if kind == "external_opus":
            reader: OpusReaderHandle
            reader, _channels = payload
            media = self._build_external_opus_description()
            mode = self._stream_mode_capture()
            await self.ntg.set_stream_sources(ntg_id, mode, media)

            ctrl = _StreamControl()
            self._streams[chat_id] = ctrl
            ctrl.task = asyncio.create_task(self._pump_opus_frames(chat_id, ntg_id, reader, ctrl))
            return True

        audio_cmd, video_cmd, audio_fmt, _is_video = payload
        media = self._build_shell_media_description(audio_cmd, video_cmd, audio_fmt)
        mode = self._stream_mode_capture()
        await self.ntg.set_stream_sources(ntg_id, mode, media)
        return False

    async def _pump_opus_frames(
        self,
        chat_id: int,
        ntg_id: int,
        reader: OpusReaderHandle,
        ctrl: _StreamControl,
    ) -> None:
        dev = getattr(self._ntg_mod, "StreamDevice", None)
        mic = dev.MICROPHONE if dev is not None else "microphone"
        meta = self._build_opus_frame_data()
        loop = asyncio.get_running_loop()
        next_deadline = loop.time()
        jitter_prime = 5
        natural_eof = False

        try:
            while not ctrl.cancelled:
                if ctrl.paused:
                    await ctrl.resume_event.wait()
                    next_deadline = loop.time()
                    continue
                pkt = await reader.next_packet()
                if pkt is None:
                    natural_eof = True
                    break
                data, dur_us = pkt
                await self.ntg.send_external_frame(ntg_id, mic, data, meta)
                next_deadline += dur_us / 1_000_000.0
                if jitter_prime > 0:
                    jitter_prime -= 1
                    continue
                now = loop.time()
                if next_deadline > now:
                    await asyncio.sleep(next_deadline - now)
                elif now - next_deadline > 0.2:
                    next_deadline = now
        except asyncio.CancelledError:
            return
        except Exception as exc:
            log.debug("External Opus pump ended for chat %s: %s", chat_id, exc)
        finally:
            await reader.close()

        if natural_eof and not ctrl.cancelled and self._on_stream_end is not None:
            await asyncio.sleep(DRAIN_AFTER_EOF_SECS)
            if not ctrl.cancelled:
                await self._on_stream_end(chat_id, False)

    def _stream_mode_capture(self) -> Any:
        if self._ntg_mod is not None and hasattr(self._ntg_mod, "StreamMode"):
            return self._ntg_mod.StreamMode.CAPTURE
        return "capture"

    def _build_external_opus_description(self) -> Any:
        mod = self._ntg_mod
        if mod is None:
            return {"microphone": {"media_source": "external", "sample_rate": 48000, "channel_count": 2, "format": "ogg"}}
        return mod.MediaDescription(
            microphone=mod.AudioDescription(
                media_source=mod.MediaSource.EXTERNAL,
                sample_rate=48_000,
                channel_count=2,
                input="",
                keep_open=True,
                format=mod.Format.OGG,
            )
        )

    def _build_shell_media_description(
        self, audio_cmd: str, video_cmd: Optional[str], audio_fmt: str
    ) -> Any:
        mod = self._ntg_mod
        if mod is None:
            return {"microphone": {"input": audio_cmd, "format": audio_fmt}, "camera": {"input": video_cmd} if video_cmd else None}
        fmt = mod.Format.OGG if audio_fmt == "ogg" else mod.Format.PCM
        mic = mod.AudioDescription(
            media_source=mod.MediaSource.SHELL,
            sample_rate=48_000,
            channel_count=2,
            input=audio_cmd,
            format=fmt,
        )
        cam = (
            mod.VideoDescription(
                media_source=mod.MediaSource.SHELL,
                width=1280,
                height=720,
                fps=30,
                input=video_cmd,
                format=mod.Format.I420,
            )
            if video_cmd
            else None
        )
        return mod.MediaDescription(microphone=mic, camera=cam)

    def _build_opus_frame_data(self) -> Any:
        mod = self._ntg_mod
        if mod is None:
            return {"codec": "opus"}
        return mod.FrameData(
            absolute_capture_timestamp_ms=0,
            rotation=mod.VideoRotation.ROTATION_0,
            width=0,
            height=0,
            codec=mod.Codec.OPUS,
            keyframe=False,
        )

    # ── Pyrogram raw MTProto helpers (RAM-cached) ─────────────────────────

    async def _resolve_channel_access_hash(self, chat_id: int) -> Tuple[int, int]:
        cached = self.channel_cache.get(chat_id)
        if cached is not None:
            return cached
        ch_id = raw_channel_id(chat_id)
        if ch_id is None:
            raise ValueError(f"Unsupported supergroup chat_id {chat_id}")
        from pyrogram.raw import functions, types  # type: ignore[import-not-found]

        resp = await self.client.invoke(
            functions.channels.GetChannels(
                id=[types.InputChannel(channel_id=ch_id, access_hash=0)]
            )
        )
        for ch in getattr(resp, "chats", []):
            if getattr(ch, "id", None) == ch_id and getattr(ch, "access_hash", None) is not None:
                pair = (ch_id, int(ch.access_hash))
                self.channel_cache[chat_id] = pair
                return pair
        raise RuntimeError(f"Could not resolve channel access_hash for {chat_id}")

    async def _resolve_call_cached(self, chat_id: int) -> Any:
        cached = self.call_cache.get(chat_id)
        if cached is not None:
            return cached
        from pyrogram.raw import functions, types  # type: ignore[import-not-found]

        if raw_channel_id(chat_id) is not None:
            ch_id, access_hash = await self._resolve_channel_access_hash(chat_id)
            full = await self.client.invoke(
                functions.channels.GetFullChannel(
                    channel=types.InputChannel(channel_id=ch_id, access_hash=access_hash)
                )
            )
            call = getattr(full.full_chat, "call", None)
            if call is None:
                call = await self._create_group_call(
                    types.InputPeerChannel(channel_id=ch_id, access_hash=access_hash)
                )
        else:
            basic_id = abs(chat_id)
            full = await self.client.invoke(
                functions.messages.GetFullChat(chat_id=basic_id)
            )
            call = getattr(full.full_chat, "call", None)
            if call is None:
                call = await self._create_group_call(
                    types.InputPeerChat(chat_id=basic_id)
                )
        self.call_cache[chat_id] = call
        return call

    async def _create_group_call(self, peer: Any) -> Any:
        from pyrogram.raw import functions, types  # type: ignore[import-not-found]

        updates = await self.client.invoke(
            functions.phone.CreateGroupCall(
                peer=peer,
                random_id=int(time.time_ns()) & 0x7FFF_FFFF,
            )
        )
        for upd in getattr(updates, "updates", []):
            call = getattr(upd, "call", None)
            if call is not None and hasattr(call, "id") and hasattr(call, "access_hash"):
                return types.InputGroupCall(id=call.id, access_hash=call.access_hash)
        raise RuntimeError("CreateGroupCall response missing UpdateGroupCall")

    async def _join_group_call(
        self, call: Any, params_json: str, is_video: bool
    ) -> str:
        from pyrogram.raw import functions, types  # type: ignore[import-not-found]

        updates = await self.client.invoke(
            functions.phone.JoinGroupCall(
                call=call,
                join_as=types.InputPeerSelf(),
                params=types.DataJSON(data=params_json),
                muted=False,
                video_stopped=not is_video,
            )
        )
        for upd in getattr(updates, "updates", []):
            params = getattr(upd, "params", None)
            if params is not None and hasattr(params, "data"):
                return str(params.data)
        raise RuntimeError("JoinGroupCall response missing UpdateGroupCallConnection")

    async def _edit_self_muted(
        self, call: Any, muted: bool, video_stopped: bool
    ) -> None:
        from pyrogram.raw import functions, types  # type: ignore[import-not-found]

        try:
            await self.client.invoke(
                functions.phone.EditGroupCallParticipant(
                    call=call,
                    participant=types.InputPeerSelf(),
                    muted=muted,
                    video_stopped=video_stopped,
                )
            )
        except Exception as exc:
            log.debug("EditGroupCallParticipant failed: %s", exc)

    async def _leave_group_call(self, call: Any) -> None:
        from pyrogram.raw import functions  # type: ignore[import-not-found]

        try:
            await self.client.invoke(functions.phone.LeaveGroupCall(call=call, source=0))
        except Exception as exc:
            log.debug("LeaveGroupCall failed: %s", exc)

    async def _get_group_participants(self, call: Any) -> int:
        from pyrogram.raw import functions  # type: ignore[import-not-found]

        resp = await self.client.invoke(
            functions.phone.GetGroupParticipants(
                call=call, ids=[], sources=[], offset="", limit=100
            )
        )
        return int(getattr(resp, "count", 0))
