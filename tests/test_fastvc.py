import asyncio
import unittest

from fastvc import (
    COPYRIGHT_NOTICE,
    FastVC,
    INSTALL_FASTVC_CMD,
    build_shell_command,
    check_fastvc_status,
    is_stale_call_error,
    log_startup_banner,
    ntg_chat_id,
    opus_packet_duration_us,
    raw_channel_id,
    warn_if_fastvc_missing,
)


class _FakeNTG:
    def __init__(self):
        self.conn_cb = None
        self.end_cb = None
        self.calls = []
        self._created = set()

    def on_connection_change(self, cb):
        self.conn_cb = cb

    def on_stream_end(self, cb):
        self.end_cb = cb

    async def create_call(self, ntg_id):
        self.calls.append(("create_call", ntg_id))
        if ntg_id in self._created:
            raise RuntimeError("ConnectionError: Connection cannot be initialized more than once.")
        self._created.add(ntg_id)
        return '{"transport":"fake"}'

    async def connect(self, ntg_id, params, presentation):
        self.calls.append(("connect", ntg_id))
        if self.conn_cb:
            class _Info:
                state = "CONNECTED"
            self.conn_cb(ntg_id, _Info())

    async def set_stream_sources(self, ntg_id, mode, media):
        self.calls.append(("set_stream_sources", ntg_id, media))

    async def send_external_frame(self, ntg_id, dev, data, meta):
        self.calls.append(("send_external_frame", ntg_id, len(data)))

    async def pause(self, ntg_id):
        self.calls.append(("pause", ntg_id))

    async def resume(self, ntg_id):
        self.calls.append(("resume", ntg_id))

    async def mute(self, ntg_id):
        self.calls.append(("mute", ntg_id))

    async def unmute(self, ntg_id):
        self.calls.append(("unmute", ntg_id))

    async def stop(self, ntg_id):
        self.calls.append(("stop", ntg_id))
        self._created.discard(ntg_id)


class _FakePrebuf:
    def __init__(self, opus_reader=None):
        self.enabled = True
        self.started = []
        self._reader = opus_reader

    async def start_stream(self, primary_url, fallback_url=None):
        self.started.append((primary_url, fallback_url))
        return "http://127.0.0.1:41234/s/1.webm"

    def open_opus_reader(self, prebuf_url):
        return self._reader


class _FakeOpusReader:
    def __init__(self, packets):
        self.packets = list(packets)
        self.closed = False

    async def read_header(self):
        return 2

    async def next_packet(self):
        if not self.packets:
            return None
        return self.packets.pop(0)

    async def close(self):
        self.closed = True


class _FakeVC(FastVC):
    """Subclass overriding raw Pyrogram TL RPCs so unit tests run without pyrogram installed."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.resolve_count = 0
        self.join_count = 0
        self.muted_events = []
        self.leave_count = 0
        self.fail_stale_once = False

    async def _resolve_call_cached(self, chat_id):
        if chat_id in self.call_cache:
            return self.call_cache[chat_id]
        self.resolve_count += 1
        call = {"id": 999, "access_hash": 12345}
        self.call_cache[chat_id] = call
        return call

    async def _join_group_call(self, call, params_json, is_video):
        self.join_count += 1
        if self.fail_stale_once:
            self.fail_stale_once = False
            raise RuntimeError("GROUPCALL_INVALID")
        return '{"joined":true}'

    async def _edit_self_muted(self, call, muted, video_stopped):
        self.muted_events.append((muted, video_stopped))

    async def _leave_group_call(self, call):
        self.leave_count += 1


class FastVCTests(unittest.IsolatedAsyncioTestCase):
    def test_chat_id_helpers(self):
        self.assertEqual(ntg_chat_id(-1001234567890), 1234567890)
        self.assertEqual(ntg_chat_id(-123456), 123456)
        self.assertEqual(raw_channel_id(-1001234567890), 1234567890)
        self.assertIsNone(raw_channel_id(-123456))

    def test_stale_call_detection(self):
        self.assertTrue(is_stale_call_error("RPCError: GROUPCALL_INVALID"))
        self.assertTrue(is_stale_call_error("channel_invalid"))
        self.assertFalse(is_stale_call_error("timeout"))

    def test_shell_video_commands_have_no_forbidden_chars(self):
        forbidden = set("\n|&;<>{}()")
        audio_cmd, video_cmd, audio_fmt = build_shell_command(
            "http://127.0.0.1:41234/s/1.mp4", is_video=True, offset_secs=0
        )
        self.assertEqual(audio_fmt, "pcm")
        self.assertIsNotNone(video_cmd)
        self.assertFalse(any(c in forbidden for c in audio_cmd), audio_cmd)
        self.assertFalse(any(c in forbidden for c in video_cmd), video_cmd)

    def test_shell_opus_command_uses_ogg_copy(self):
        audio_cmd, video_cmd, audio_fmt = build_shell_command(
            "http://127.0.0.1:41234/s/1.webm", is_video=False, offset_secs=0
        )
        self.assertEqual(audio_fmt, "ogg")
        self.assertIsNone(video_cmd)
        self.assertIn("-c:a copy -f ogg pipe:1", audio_cmd)

    def test_opus_packet_duration_decoder(self):
        # config=0 (10ms), code=0 (1 frame) -> 10_000us
        self.assertEqual(opus_packet_duration_us(bytes([0x00])), 10_000)
        # config=1 (20ms), code=0 (1 frame) -> 20_000us
        self.assertEqual(opus_packet_duration_us(bytes([0x08])), 20_000)
        # config=1 (20ms), code=1 (2 frames) -> 40_000us
        self.assertEqual(opus_packet_duration_us(bytes([0x09])), 40_000)
        # config=16 (2.5ms), code=3, 3 frames -> 7_500us
        self.assertEqual(opus_packet_duration_us(bytes([(16 << 3) | 3, 3])), 7_500)

    async def test_prejoin_warm_and_external_opus_flow(self):
        ended = asyncio.Event()

        async def _on_end(chat_id, is_video):
            ended.set()

        reader = _FakeOpusReader([(b"\x08abc", 20_000), (b"\x08def", 20_000)])
        prebuf = _FakePrebuf(opus_reader=reader)
        ntg = _FakeNTG()
        vc = _FakeVC(client=None, ntg=ntg, prebuf=prebuf, on_stream_end=_on_end)

        pj = await vc.prejoin(-100999, is_video=False)
        self.assertGreaterEqual(pj.total_ms, 0.0)
        self.assertEqual(vc.resolve_count, 1)
        self.assertEqual(vc.join_count, 1)

        warm_url = await vc.warm_stream("https://cdn.example/a.webm")
        self.assertEqual(warm_url, "http://127.0.0.1:41234/s/1.webm")

        stats = await vc.join_and_play(-100999, "https://cdn.example/a.webm")
        self.assertTrue(stats.prejoined)
        self.assertTrue(stats.used_external_opus)
        self.assertEqual(stats.call_ms, 0.0)
        self.assertEqual(stats.join_rpc_ms, 0.0)
        self.assertEqual(stats.dtls_ms, 0.0)
        # warm_stream was reused, so start_stream was called only once
        self.assertEqual(len(prebuf.started), 1)

        await asyncio.wait_for(ended.wait(), timeout=2.0)
        self.assertTrue(reader.closed)
        frames = [c for c in ntg.calls if c[0] == "send_external_frame"]
        self.assertEqual(len(frames), 2)

        await vc.leave(-100999)
        self.assertEqual(vc.leave_count, 1)

    async def test_stale_call_cache_invalidates_and_retries(self):
        ntg = _FakeNTG()
        vc = _FakeVC(client=None, ntg=ntg, prebuf=_FakePrebuf(None))
        vc.call_cache[-100555] = {"id": 1, "access_hash": 1}
        vc.fail_stale_once = True

        await vc.prejoin(-100555, is_video=False)
        self.assertEqual(vc.resolve_count, 1)
        self.assertEqual(vc.join_count, 2)

    async def test_duplicate_create_call_recovers_cleanly(self):
        ntg = _FakeNTG()
        ntg._created.add(555)
        vc = _FakeVC(client=None, ntg=ntg, prebuf=_FakePrebuf(None))
        params = await vc._create_call_clean(555)
        self.assertIn("fake", params)

    async def test_prejoin_does_not_clobber_active_call(self):
        ntg = _FakeNTG()
        vc = _FakeVC(client=None, ntg=ntg, prebuf=_FakePrebuf(None))
        vc.active_calls[-100777] = {"id": 7, "access_hash": 7}
        pj = await vc.prejoin(-100777, is_video=False)
        self.assertEqual(pj.total_ms, 0.0)
        self.assertEqual(vc.join_count, 0)

    def test_compat_status_banner_and_velox_warning(self):
        status = check_fastvc_status()
        self.assertIn("rust_core", status)
        self.assertEqual(status["install_cmd"], INSTALL_FASTVC_CMD)
        self.assertEqual(status["copyright"], COPYRIGHT_NOTICE)

        with self.assertLogs("fastvc", level="INFO") as cm:
            log_startup_banner(force=True)
        joined = "\n".join(cm.output)
        self.assertIn("SUDEEPBOTS", joined)

        with self.assertLogs("fastvc.velox", level="INFO") as cm2:
            active = warn_if_fastvc_missing()
        self.assertEqual(active, status["rust_core"])
        joined2 = "\n".join(cm2.output)
        self.assertIn("SUDEEPBOTS", joined2)
        if not status["rust_core"]:
            self.assertIn("pip install", joined2)


if __name__ == "__main__":
    unittest.main()
