"""Depth-safe copies of JSON trees received from other users."""

from __future__ import annotations

import json
import math
import re
from typing import Any


def copy_json(value: Any) -> Any:
    """Copy a JSON tree through the C codec.

    Event trees come from other users and can nest deeper than deepcopy's
    Python-level recursion allows, which would raise RecursionError where
    one event must not stop sync.
    """
    return json.loads(json.dumps(value))


def validate_json_text(value: Any) -> bool:
    """Reject values that cannot be represented as UTF-8 JSON without rewriting."""
    try:
        json.dumps(value, ensure_ascii=False, allow_nan=False).encode()
    except (ValueError, RecursionError):
        return False
    return True


def decode_event_json(body: bytes) -> Any:
    """Keep event JSON encodable without changing valid surrogate pairs."""
    if b"\\ud" in body or b"\\uD" in body:
        body = _SURROGATE_ESCAPE.sub(_replace_surrogate, body)
    return json.loads(body, parse_float=_finite_float, parse_constant=lambda _: None)


def _finite_float(value: str) -> float | None:
    number = float(value)
    return number if math.isfinite(number) else None


# Match pairs and escaped backslashes first; neither needs to be replaced.
_SURROGATE_ESCAPE = re.compile(
    rb"\\\\|\\u[dD][89aAbB][0-9a-fA-F]{2}\\u[dD][c-fC-F][0-9a-fA-F]{2}"
    rb"|\\u[dD][89a-fA-F][0-9a-fA-F]{2}"
)


def _replace_surrogate(match: re.Match[bytes]) -> bytes:
    escape = match[0]
    return rb"\ufffd" if len(escape) == 6 else escape


def event_id_or_none(source: dict) -> str | None:
    event_id = source.get("event_id")
    return event_id if isinstance(event_id, str) else None
