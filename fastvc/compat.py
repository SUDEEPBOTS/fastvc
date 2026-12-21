"""Runtime compatibility checks, install guidance, and startup copyright notice."""

from __future__ import annotations

import importlib.metadata
import logging
import threading
from typing import Any, Dict, Optional

from .prebuf import HAS_RUST_CORE

COPYRIGHT_NOTICE = "© 2026 SUDEEPBOTS | https://github.com/SUDEEPBOTS/fastvc | MIT License"
INSTALL_FASTVC_CMD = 'pip install "fastvc[tg,fast]"'
INSTALL_NTGCALLS_CMD = 'pip install "ntgcalls>=2.0"'

_BANNER_LOCK = threading.Lock()
_BANNER_SHOWN = False


def _pkg_version(name: str) -> Optional[str]:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return None


def _parse_major(version: Optional[str]) -> Optional[int]:
    if not version:
        return None
    digits = ""
    for ch in version.strip():
        if ch.isdigit():
            digits += ch
        else:
            break
    return int(digits) if digits else None


def check_fastvc_status() -> Dict[str, Any]:
    """Inspect installed `fastvc`, Rust `_core`, `ntgcalls`, and `py-tgcalls` versions."""
    ntg_ver = _pkg_version("ntgcalls")
    pytg_ver = _pkg_version("py-tgcalls")
    ntg_major = _parse_major(ntg_ver)
    ntg_ok = ntg_ver is not None and (ntg_major is None or ntg_major >= 2)
    return {
        "fastvc_version": _pkg_version("fastvc") or "0.1.1",
        "rust_core": HAS_RUST_CORE,
        "ntgcalls_version": ntg_ver,
        "ntgcalls_compatible": ntg_ok,
        "pytgcalls_version": pytg_ver,
        "install_cmd": INSTALL_FASTVC_CMD,
        "copyright": COPYRIGHT_NOTICE,
    }


def log_startup_banner(logger: Optional[logging.Logger] = None, *, force: bool = False) -> None:
    """Log the `fastvc` copyright notice and actionable warnings once per process."""
    global _BANNER_SHOWN
    with _BANNER_LOCK:
        if _BANNER_SHOWN and not force:
            return
        _BANNER_SHOWN = True

    log = logger or logging.getLogger("fastvc")
    status = check_fastvc_status()
    ver = status["fastvc_version"]
    log.info("fastvc v%s initialized | %s", ver, COPYRIGHT_NOTICE)

    if not status["rust_core"]:
        log.warning(
            "fastvc Rust accelerator (_core) is NOT installed — streaming will run in slow fallback mode. "
            "Install prebuilt wheel with: %s",
            INSTALL_FASTVC_CMD,
        )

    if status["ntgcalls_version"] is None:
        log.warning(
            "ntgcalls is not installed — direct VC engine requires ntgcalls>=2.0. "
            "Install with: %s",
            INSTALL_NTGCALLS_CMD,
        )
    elif not status["ntgcalls_compatible"]:
        log.warning(
            "Detected legacy ntgcalls %s (py-tgcalls %s). fastvc direct mode requires ntgcalls>=2.0. "
            "Upgrade with: %s",
            status["ntgcalls_version"],
            status["pytgcalls_version"] or "unknown",
            INSTALL_NTGCALLS_CMD,
        )
