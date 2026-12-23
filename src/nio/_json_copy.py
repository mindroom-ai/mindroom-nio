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


def decode_event_json(body: bytes) -> Any:
    """Keep event JSON encodable without changing valid surrogate pairs."""
    if b"\\ud" in body or b"\\uD" in body:
        body = _SURROGATE_ESCAPE.sub(_replace_surrogate, body)
    try:
        return json.loads(
            body, parse_float=_finite_float, parse_constant=lambda _: None
        )
    except RecursionError:
        pass
    except ValueError as error:
        if "for integer string conversion" not in str(error):
            raise
    return json.loads(
        _limit_depth(body),
        parse_int=_bounded_int,
        parse_float=_finite_float,
        parse_constant=lambda _: None,
    )


def _bounded_int(value: str) -> int | None:
    try:
        return int(value)
    except ValueError:  # The JSON scanner already checked the integer syntax.
        return None


_JSON_CONTAINER = re.compile(rb'"(?:[^"\\]|\\[\s\S])*"|["{}\[\]]')
_MAX_FALLBACK_DEPTH = 64


def _limit_depth(body: bytes) -> bytes:
    """Replace deeply nested containers while respecting JSON strings and escapes."""
    stack: list[bytes] = []
    parts: list[bytes] = []
    cursor = 0
    for token in _JSON_CONTAINER.finditer(body):
        char = token[0]
        if char in (b"{", b"["):
            if len(stack) == _MAX_FALLBACK_DEPTH:
                parts.extend((body[cursor : token.start()], b"null"))
            stack.append(b"}" if char == b"{" else b"]")
        elif char in (b"}", b"]"):
            if not stack or stack.pop() != char:
                raise ValueError("unbalanced JSON container")
            if len(stack) == _MAX_FALLBACK_DEPTH:
                cursor = token.end()
        elif char == b'"':
            raise ValueError("unterminated JSON string")
    if stack:
        raise ValueError("unbalanced JSON container")
    return b"".join([*parts, body[cursor:]])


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
