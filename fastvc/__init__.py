"""fastvc — Ultra-fast Telegram voice & video chat streaming engine for Python."""

from .compat import (
    COPYRIGHT_NOTICE,
    INSTALL_FASTVC_CMD,
    check_fastvc_status,
    log_startup_banner,
)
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
from .velox import VeloxClient, warn_if_fastvc_missing

__all__ = [
    "COPYRIGHT_NOTICE",
    "FastVC",
    "HAS_RUST_CORE",
    "INSTALL_FASTVC_CMD",
    "PrebufBridge",
    "PrejoinTimings",
    "TimingStats",
    "VeloxClient",
    "build_shell_command",
    "check_fastvc_status",
    "is_stale_call_error",
    "log_startup_banner",
    "ntg_chat_id",
    "opus_packet_duration_us",
    "raw_channel_id",
    "warn_if_fastvc_missing",
]

__version__ = "0.1.1"
