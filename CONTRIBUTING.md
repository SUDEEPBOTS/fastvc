# Contributing to fastvc

Thanks for your interest in improving `fastvc`!

## Development Setup

```bash
git clone https://github.com/SUDEEPBOTS/fastvc.git
cd fastvc
pip install maturin pytest
maturin build --release --out dist
pip install --force-reinstall dist/*.whl
pytest -v
```

## Guidelines

- Keep PRs focused, small, and covered by unit tests in `tests/`.
- Run `python3 -m unittest discover -s tests -v` before opening a PR.
- Follow standard PEP 8 style for Python and `rustfmt` defaults for Rust.
- Do not commit secrets, API keys, or session strings.

## Reporting Bugs

Please open a bug report using the issue template and include your Python version, OS, `ntgcalls` version, and whether `fastvc.HAS_RUST_CORE` is `True`.
