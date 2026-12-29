"""HTTP task utility functions."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.error import URLError

from stabilize.tasks.http.constants import CONTENT_TYPES
from stabilize.tasks.output_text import output_text


def substitute_placeholders(
    text: str,
    context: dict[str, Any],
    secrets: list[str],
) -> str:
    """Replace {key} placeholders with context values."""

    def replacer(match: re.Match[str]) -> str:
        key = match.group(1)
        if key in context:
            value: str = str(context[key])
            return value
        return match.group(0)  # Keep original if not found

    return re.sub(r"\{(\w+)\}", replacer, text)


def get_charset(content_type: str) -> str:
    """Extract charset from Content-Type header."""
    match = re.search(r"charset=([^\s;]+)", content_type, re.IGNORECASE)
    return match.group(1).strip("\"'") if match else "utf-8"


def decode_body(raw: bytes, charset: str) -> str:
    """The body as text that every store can keep; UTF-8 is used for a charset Python does not know."""
    try:
        return output_text(raw.decode(charset, errors="replace"))
    except (LookupError, ValueError):
        return output_text(raw)


def format_error(error: Exception) -> str:
    """Format exception as error message."""
    if isinstance(error, URLError):
        return f"URL error: {error.reason}"
    if isinstance(error, TimeoutError):
        return "Request timed out"
    if isinstance(error, OSError):
        return f"Connection error: {error}"
    return str(error)


def guess_content_type(filename: str) -> str:
    """Guess content type from filename extension."""
    ext = Path(filename).suffix.lower()
    return CONTENT_TYPES.get(ext, "application/octet-stream")
