"""Lightweight Python client helper for Velox API with automatic `fastvc` detection.

Checks whether `fastvc` (and its Rust PyO3 core) is installed on startup and logs a
clear warning with the exact install command + copyright notice when missing so
developers know why playback falls back to slow mode.
"""

from __future__ import annotations

import json
import logging
import urllib.parse
import urllib.request
from typing import Any, Dict, Optional

from .compat import COPYRIGHT_NOTICE, INSTALL_FASTVC_CMD, check_fastvc_status

log = logging.getLogger("fastvc.velox")


def warn_if_fastvc_missing(logger: Optional[logging.Logger] = None) -> bool:
    """Check `fastvc` acceleration status and log a warning + copyright notice if missing.

    Returns `True` when `fastvc` with its compiled Rust core is active.
    """
    target = logger or log
    status = check_fastvc_status()
    if status["rust_core"]:
        target.info(
            "Velox acceleration active via fastvc v%s | %s",
            status["fastvc_version"],
            COPYRIGHT_NOTICE,
        )
        return True

    target.warning(
        "fastvc Rust acceleration is NOT installed — streaming will run in slow mode. "
        "Install with: %s | %s",
        INSTALL_FASTVC_CMD,
        COPYRIGHT_NOTICE,
    )
    return False


class VeloxClient:
    """Minimal Python client for the Velox media resolve API."""

    def __init__(
        self,
        api_key: str,
        base_url: str = "https://velox.yukiapi.site",
        *,
        country: Optional[str] = None,
        timeout: float = 15.0,
        logger: Optional[logging.Logger] = None,
    ) -> None:
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.country = country
        self.timeout = timeout
        self._log = logger or log
        self.fastvc_active = warn_if_fastvc_missing(self._log)

    def resolve(
        self,
        query: Optional[str] = None,
        *,
        video_id: Optional[str] = None,
        nocache: bool = False,
        country: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Resolve a search query or YouTube video ID via `/api/resolve`."""
        params: Dict[str, str] = {"key": self.api_key}
        if video_id:
            params["v"] = video_id
        elif query:
            params["q"] = query
        else:
            raise ValueError("Provide either `query` or `video_id`.")
        if nocache:
            params["nocache"] = "1"
        region = country if country is not None else self.country
        if region:
            params["country"] = region

        url = f"{self.base_url}/api/resolve?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(url, headers={"User-Agent": "fastvc-velox/0.1.1"})
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
