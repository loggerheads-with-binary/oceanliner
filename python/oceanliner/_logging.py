"""Logging configuration. Rust logs via ``tracing`` straight to stderr."""

from __future__ import annotations

from typing import Literal

from oceanliner import oceanliner as _ext

__all__ = ["configure_logging"]


def configure_logging(level: str = "INFO", fmt: Literal["text", "json"] | None = None) -> None:
    """Set the Rust log level (``OCEANLINER_LOG`` overrides it when set).

    ``fmt`` (default: ``OCEANLINER_LOG_FORMAT``, else ``text``) is fixed by the
    first call; later calls only change the level. Raises ``ValueError`` on bad input.
    """
    _ext.init_logging(level, fmt)
