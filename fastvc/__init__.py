"""fastvc — Ultra-fast Telegram voice & video chat streaming engine for Python."""

from .engine import (
    FastVC,
    PrejoinTimings,
    TimingStats,
    build_shell_command,
    is_stale_call_error,
    ntg_chat_id,
    raw_channel_id,
)
from .prebuf import (
    HAS_RUST_CORE,
    PrebufBridge,
    opus_packet_duration_us,
)

__all__ = [
    "FastVC",
    "HAS_RUST_CORE",
    "PrebufBridge",
    "PrejoinTimings",
    "TimingStats",
    "build_shell_command",
    "is_stale_call_error",
    "ntg_chat_id",
    "opus_packet_duration_us",
    "raw_channel_id",
]

__version__ = "0.1.0"
