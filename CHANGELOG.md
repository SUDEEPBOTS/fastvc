# Changelog

All notable changes to `fastvc` are documented in this file.

## [0.1.1] - 2026-12-21

### Added
- `fastvc.compat`: runtime environment check (`check_fastvc_status`, `log_startup_banner`) with once-per-process copyright notice, Rust core check, and `ntgcalls` / `py-tgcalls` compatibility hints.
- `fastvc.velox`: lightweight `VeloxClient` helper that detects `fastvc` acceleration and warns cleanly with install instructions (`pip install "fastvc[tg,fast]"`) when running without it.
- Repository community files: `CONTRIBUTING.md`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, `CHANGELOG.md`, issue/PR templates, Dependabot config, and `examples/quickstart.py`.

## [0.1.0] - 2026-12-21

### Added
- Initial release of `fastvc`: direct `NTgCalls` + Pyrogram low-latency VC engine (`FastVC`).
- Optional Rust PyO3 accelerator (`fastvc._core`) with parallel HTTP Range pre-buffering and pure-Rust incremental WebM/Opus demuxing.
- Speculative `prejoin()`, `warm_stream()`, background unmute, RAM `channel_cache` / `call_cache`, and NTgCalls-safe `ffmpeg` Shell fallback.
- Prebuilt `abi3-py39` wheels for Linux (`manylinux_2_28_x86_64`), macOS (`arm64`), Windows (`amd64`), and source distribution.
