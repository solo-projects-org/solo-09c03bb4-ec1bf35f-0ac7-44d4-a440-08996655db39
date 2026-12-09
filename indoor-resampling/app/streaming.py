"""Incremental, bounded-memory decoding of the check request body.

The original endpoint relied on FastAPI/Starlette to buffer the whole body
(``Request.body()`` -> one contiguous ``bytes``) and then build a generic
``json`` object tree (``Request.json()``); both copies stay reachable from the
``Request`` while Pydantic validates and :func:`app.resampling.analyze` runs.
For a 50k-particle frame that keeps the raw body, the generic tree and the
validated model lists alive at the same time.

This module provides :class:`CheckFrameParser`, a small schema-aware JSON
tokenizer that is fed the ASGI byte stream chunk by chunk:

* every token carries explicit cross-chunk state, so a chunk boundary may fall
  inside a multi-byte UTF-8 sequence, a ``\\uXXXX`` escape, a number or a
  literal -- the result is identical to decoding the complete body at once;
* only the six request fields are accumulated; the three particle arrays are
  appended in their native JSON types directly (strings stay ``str``, numbers
  become ``int``/``float`` exactly like :func:`json.loads`); no whole-body
  buffer and no generic object tree are ever retained;
* grammar errors raise :class:`FrameParseError` at the byte where they become
  definite, which lets the endpoint answer 422 while the upload is still
  arriving;
* after the single top-level object closes, only JSON whitespace is accepted
  until the stream ends -- a trailing second JSON value or garbage is a 422.

The parser implements the RFC 8259 grammar strictly enough to match
:func:`json.loads` on every payload the API accepts (and rejects the same
malformed inputs).
"""

from __future__ import annotations

import re
from typing import Any, Optional

__all__ = ["CheckFrameParser", "FrameParseError", "FIELD_KIND"]


class FrameParseError(ValueError):
    """The request body is not a valid single JSON ``CheckRequest`` frame."""


# Field routing table.  ``array:*`` fields accumulate one JSON scalar per
# element; ``int`` fields are scalar integers (bool/string coercion is left
# to the existing Pydantic model, exactly as on the original path).
FIELD_KIND: dict[str, str] = {
    "particle_ids": "array:str",
    "corridors": "array:int",
    "log_weights": "array:scalar",
    "target_corridor": "int",
    "n": "int",
    "observed_parent_prefix": "array:str",
}

_WS = frozenset((0x20, 0x09, 0x0A, 0x0D))  # space, tab, LF, CR
_SIMPLE_ESCAPES = {
    ord('"'): '"',
    ord("\\"): "\\",
    ord("/"): "/",
    ord("b"): "\b",
    ord("f"): "\f",
    ord("n"): "\n",
    ord("r"): "\r",
    ord("t"): "\t",
}
_NUMBER_GRAMMAR = re.compile(
    r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"
)

# Bytes inside a JSON string that require per-byte state handling: the closing
# quote, the escape introducer and raw control characters.  Everything else
# (including whole UTF-8 multi-byte sequences) is plain string content and is
# batched in C-level scans, which keeps the byte-by-byte state machine off the
# dominant payload path.
_STRING_SPECIAL_RE = re.compile(rb'[\x00-\x1f"\\]')

# Lexer/structural modes.
_M_ROOT = "root"
_M_KEY = "key"            # expecting an object key string or '}'
_M_COLON = "colon"        # key parsed, expecting ':'
_M_VALUE = "value"        # expecting the first byte of a value
_M_ELEM_SEP = "elem_sep"  # inside an array, after an element
_M_MEMBER_SEP = "member_sep"  # inside the root object, after a member
_M_STRING = "string"
_M_ESCAPE = "escape"
_M_UNICODE = "unicode"
_M_NUMBER = "number"
_M_LITERAL = "literal"
_M_TRAILING = "trailing"

_MISSING = object()


class _Frame:
    __slots__ = ("kind", "field", "items", "key", "after_comma")

    def __init__(self, kind: str, field: Optional[str] = None,
                 items: Optional[list] = None) -> None:
        self.kind = kind          # "obj" | "arr"
        self.field = field        # root field name for array frames
        self.items = items        # accumulator list for array frames
        self.key: Optional[str] = None  # pending root-object key
        # True right after a comma: a closing bracket/brace there is a
        # forbidden trailing comma rather than an empty container close.
        self.after_comma = False


class CheckFrameParser:
    """Incremental parser for one ``/api/resampling/check`` JSON body.

    Usage::

        parser = CheckFrameParser()
        async for chunk in request.stream():
            parser.feed(chunk)   # may raise FrameParseError mid-upload
        data = parser.finish()   # validates end-of-frame framing
        request = CheckRequest.model_validate(data)
    """

    def __init__(self) -> None:
        self._buf = bytearray()
        self._pos = 0
        self._bytes_seen = 0

        self.mode: str = _M_ROOT
        self.stack: list[_Frame] = []
        self.root_closed = False

        # Completed root fields.
        self.fields: dict[str, Any] = {}
        self.lists: dict[str, list] = {}

        # Per-token reassembly state.
        self._str_role: Optional[str] = None  # "key" | "value"
        self._str_parts: list[str] = []
        self._str_raw = bytearray()
        self._u_nibbles = bytearray()
        self._num_raw = bytearray()
        self._lit_raw = bytearray()
        # Pending high surrogate from a just-completed \uXXXX escape, waiting
        # for the adjacent low surrogate (JSON surrogate pairs must combine into
        # one non-BMP character, exactly as json.loads does).
        self._pending_high: Optional[int] = None
        # Leading UTF-8 BOM (EF BB BF), which json.loads accepts; tracked
        # across chunk boundaries just like any other split UTF-8 sequence.
        self._bom_state = 0

    # ------------------------------------------------------------------ #
    # Public feed API
    # ------------------------------------------------------------------ #
    def feed(self, chunk: bytes) -> None:
        """Consume one received byte chunk.

        The chunk is copied into a small rolling buffer and scanned; bytes
        belonging to a token that is still open at the chunk boundary stay in
        the token reassembly state.  Raises :class:`FrameParseError` as soon
        as a definite grammar/framing violation is encountered.
        """
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise FrameParseError("parser feed expects bytes")
        self._buf.extend(chunk)
        buf = self._buf
        while self._pos < len(buf):
            if self.mode == _M_STRING:
                # Fast path: batch the plain content run up to the next
                # quote/escape/control byte, then let the normal state handler
                # process that single special byte.  Cross-chunk partial UTF-8
                # sequences simply remain in ``_str_raw`` until completed.
                self._consume_string_run(buf)
                continue
            b = buf[self._pos]
            self._pos += 1
            self._bytes_seen += 1
            self._step(b)
        # Everything in the rolling buffer has been scanned; drop it so the
        # retained buffer never exceeds the largest received chunk.
        if self._pos:
            del self._buf[: self._pos]
            self._pos = 0

    def _consume_string_run(self, buf: bytearray) -> None:
        match = _STRING_SPECIAL_RE.search(buf, self._pos)
        if match is None:
            run = buf[self._pos:]
            if run:
                self._str_raw.extend(run)
                self._bytes_seen += len(run)
            self._pos = len(buf)
            return
        idx = match.start()
        if idx > self._pos:
            run = buf[self._pos:idx]
            self._str_raw.extend(run)
            self._bytes_seen += len(run)
        special = buf[idx]
        self._pos = idx + 1
        self._bytes_seen += 1
        self._step_string(special)

    def finish(self) -> dict[str, Any]:
        """Declare the body stream complete and return the field dict.

        The returned dict uses exactly the six ``CheckRequest`` field names
        and is suitable for ``CheckRequest.model_validate``.
        """
        mode = self.mode
        if mode == _M_TRAILING:
            return self.as_dict()
        if mode in (_M_STRING, _M_ESCAPE, _M_UNICODE):
            raise self._err("unterminated JSON string")
        if mode == _M_NUMBER:
            raise self._err("unterminated JSON number")
        if mode == _M_LITERAL:
            raise self._err("unterminated JSON literal")
        if mode == _M_ROOT:
            raise self._err("request body is empty; expected a JSON object")
        raise self._err("unexpected end of JSON input")

    def as_dict(self) -> dict[str, Any]:
        return {
            "particle_ids": self.lists.get("particle_ids", []),
            "corridors": self.lists.get("corridors", []),
            "log_weights": self.lists.get("log_weights", []),
            "target_corridor": self.fields.get("target_corridor"),
            "n": self.fields.get("n"),
            "observed_parent_prefix": self.lists.get(
                "observed_parent_prefix", []
            ),
        }

    def close(self) -> None:
        """Drop accumulator references early (after Pydantic validation)."""
        self._str_parts.clear()
        self._str_raw.clear()
        self._u_nibbles.clear()
        self._num_raw.clear()
        self._lit_raw.clear()
        self._buf.clear()
        self.fields.clear()
        self.lists.clear()
        self.stack.clear()

    # ------------------------------------------------------------------ #
    # Error helper
    # ------------------------------------------------------------------ #
    def _err(self, message: str) -> FrameParseError:
        return FrameParseError(f"invalid JSON request at byte {self._bytes_seen}: {message}")

    # ------------------------------------------------------------------ #
    # Byte dispatch
    # ------------------------------------------------------------------ #
    def _step(self, b: int) -> None:
        mode = self.mode
        if mode == _M_STRING:
            self._step_string(b)
        elif mode == _M_ESCAPE:
            self._step_escape(b)
        elif mode == _M_UNICODE:
            self._step_unicode(b)
        elif mode == _M_NUMBER:
            self._step_number(b)
        elif mode == _M_LITERAL:
            self._step_literal(b)
        else:
            self._step_structural(b)

    def _step_structural(self, b: int) -> None:
        if b in _WS:
            return
        mode = self.mode

        if mode == _M_TRAILING:
            raise self._err(
                "unexpected trailing content after the top-level JSON object "
                "(only whitespace is allowed)"
            )

        if mode == _M_ROOT:
            # Consume an optional leading UTF-8 BOM (possibly split across
            # chunks) before requiring the opening '{'.
            if self._bom_state == 0 and b == 0xEF:
                self._bom_state = 1
                return
            if self._bom_state == 1:
                if b == 0xBB:
                    self._bom_state = 2
                    return
                raise self._err("request body must be a JSON object")
            if self._bom_state == 2:
                if b == 0xBF:
                    self._bom_state = 0
                    return
                raise self._err("request body must be a JSON object")
            if b != 0x7B:  # '{'
                raise self._err("request body must be a JSON object")
            self.stack.append(_Frame("obj"))
            self.mode = _M_KEY
            return

        if mode == _M_KEY:
            if b == 0x22:  # '"'
                self._start_string("key")
            elif b == 0x7D:  # '}'
                if self.stack[-1].after_comma:
                    raise self._err("trailing comma before '}' in object")
                self._close_root()
            else:
                raise self._err("expected an object key string or '}'")
            return

        if mode == _M_COLON:
            if b != 0x3A:  # ':'
                raise self._err("expected ':' after object key")
            self.mode = _M_VALUE
            return

        if mode == _M_VALUE:
            self._start_value(b)
            return

        if mode == _M_ELEM_SEP:
            if b == 0x2C:  # ','
                self.stack[-1].after_comma = True
                self.mode = _M_VALUE
            elif b == 0x5D:  # ']'
                self._close_array()
            else:
                raise self._err("expected ',' or ']' in array")
            return

        if mode == _M_MEMBER_SEP:
            if b == 0x2C:  # ','
                self.stack[-1].after_comma = True
                self.mode = _M_KEY
            elif b == 0x7D:  # '}'
                self._close_root()
            else:
                raise self._err("expected ',' or '}' in object")
            return

        raise self._err(f"internal parser state {mode!r}")  # pragma: no cover

    # ------------------------------------------------------------------ #
    # Structural transitions
    # ------------------------------------------------------------------ #
    def _start_value(self, b: int) -> None:
        frame = self.stack[-1]
        if frame.kind == "arr":
            if b == 0x5D:  # ']' -> empty array (or trailing-comma error)
                if frame.after_comma:
                    raise self._err("trailing comma before ']' in array")
                self._close_array()
                return
            if b in (0x5B, 0x7B):  # '[' or '{'
                raise self._err("nested arrays/objects are not allowed here")
            self._start_scalar(b)
            return

        # Root object member value; frame.key names the field.
        field = frame.key
        kind = FIELD_KIND.get(field)
        if kind is None:  # pragma: no cover - keys are checked on completion
            raise self._err(f"unknown field {field!r}")
        if kind.startswith("array:"):
            if b != 0x5B:  # '['
                raise self._err(f"field {field!r} must be a JSON array")
            items: list = []
            self.lists[field] = items
            self.stack.append(_Frame("arr", field=field, items=items))
            self.mode = _M_VALUE
            return
        # Scalar field (n / target_corridor).
        if b in (0x5B, 0x7B):
            raise self._err(f"field {field!r} must be a scalar")
        self._start_scalar(b)

    def _start_scalar(self, b: int) -> None:
        if b == 0x22:  # '"'
            self._start_string("value")
        elif 0x30 <= b <= 0x39 or b == 0x2D:  # digit or '-'
            self._num_raw = bytearray((b,))
            self.mode = _M_NUMBER
        elif b in (0x74, 0x66, 0x6E):  # t / f / n
            self._lit_raw = bytearray((b,))
            self.mode = _M_LITERAL
        else:
            raise self._err("expected a JSON value")

    def _on_key(self, key: str) -> None:
        frame = self.stack[-1]
        if frame.kind != "obj":  # pragma: no cover
            raise self._err("key outside object")
        if key not in FIELD_KIND:
            allowed = ", ".join(sorted(FIELD_KIND))
            raise FrameParseError(
                f"invalid JSON request at byte {self._bytes_seen}: "
                f"unexpected field {key!r}; allowed fields: {allowed}"
            )
        frame.key = key
        frame.after_comma = False
        self.mode = _M_COLON

    def _emit_value(self, value: Any) -> None:
        frame = self.stack[-1]
        if frame.kind == "arr":
            assert frame.items is not None
            frame.items.append(value)
            frame.after_comma = False
            self.mode = _M_ELEM_SEP
        else:
            field = frame.key
            assert field is not None
            self.fields[field] = value
            frame.key = None
            self.mode = _M_MEMBER_SEP

    def _close_array(self) -> None:
        frame = self.stack.pop()
        if frame.kind != "arr":  # pragma: no cover
            raise self._err("']' without open array")
        # The enclosing root object remains on the stack with its key set.
        self.mode = _M_MEMBER_SEP

    def _close_root(self) -> None:
        frame = self.stack.pop()
        if frame.kind != "obj" or self.stack:
            raise self._err("unexpected closing brace")
        self.root_closed = True
        self.mode = _M_TRAILING

    # ------------------------------------------------------------------ #
    # Strings (UTF-8 chunk-safe)
    # ------------------------------------------------------------------ #
    def _start_string(self, role: str) -> None:
        self._str_role = role
        self._str_parts = []
        self._str_raw = bytearray()
        self._u_nibbles = bytearray()
        self._pending_high = None
        self.mode = _M_STRING

    def _flush_string_bytes(self) -> None:
        if self._str_raw:
            try:
                self._str_parts.append(bytes(self._str_raw).decode("utf-8"))
            except UnicodeDecodeError as exc:
                raise self._err("string is not valid UTF-8") from exc
            self._str_raw.clear()
            # Raw literal content between two \u escapes breaks adjacency of a
            # possible surrogate pair.
            self._pending_high = None

    def _step_string(self, b: int) -> None:
        if b == 0x22:  # closing quote
            self._flush_string_bytes()
            value = "".join(self._str_parts)
            role = self._str_role
            self._str_role = None
            if role == "key":
                self._on_key(value)
            else:
                self._emit_value(value)
        elif b == 0x5C:  # backslash -> escape
            self._flush_string_bytes()
            self.mode = _M_ESCAPE
        elif b < 0x20:
            raise self._err("unescaped control character in string")
        else:
            # Accumulate raw UTF-8 bytes; a multi-byte sequence may be split
            # across feeds and is reassembled here before decoding.
            self._str_raw.append(b)

    def _step_escape(self, b: int) -> None:
        mapped = _SIMPLE_ESCAPES.get(b)
        if mapped is not None:
            self._pending_high = None  # a simple escape cannot complete a pair
            self._str_parts.append(mapped)
            self.mode = _M_STRING
        elif b == 0x75:  # 'u'
            self._u_nibbles = bytearray()
            self.mode = _M_UNICODE
        else:
            raise self._err(f"invalid JSON escape sequence \\x{b:02x}")

    def _step_unicode(self, b: int) -> None:
        if 0x30 <= b <= 0x39:
            nibble = b - 0x30
        elif 0x41 <= b <= 0x46:
            nibble = b - 0x41 + 10
        elif 0x61 <= b <= 0x66:
            nibble = b - 0x61 + 10
        else:
            raise self._err("invalid \\uXXXX escape: four hex digits required")
        self._u_nibbles.append(nibble)
        if len(self._u_nibbles) == 4:
            nib = self._u_nibbles
            codepoint = (nib[0] << 12) | (nib[1] << 8) | (nib[2] << 4) | nib[3]
            if 0xD800 <= codepoint <= 0xDBFF:
                # High surrogate: hold it until the adjacent escape arrives.
                self._pending_high = codepoint
                self._str_parts.append(chr(codepoint))
            elif 0xDC00 <= codepoint <= 0xDFFF and self._pending_high is not None:
                high = self._pending_high
                combined = 0x10000 + ((high - 0xD800) << 10) + (codepoint - 0xDC00)
                # Replace the standalone high-surrogate chunk emitted above.
                self._str_parts[-1] = chr(combined)
                self._pending_high = None
            else:
                # Lone low surrogate (or a non-surrogate after a lone high).
                self._pending_high = None
                self._str_parts.append(chr(codepoint))
            self.mode = _M_STRING

    # ------------------------------------------------------------------ #
    # Numbers and literals (token-boundary chunk-safe)
    # ------------------------------------------------------------------ #
    def _step_number(self, b: int) -> None:
        if (
            0x30 <= b <= 0x39
            or b in (0x2E, 0x65, 0x45, 0x2B, 0x2D)  # . e E + -
        ):
            self._num_raw.append(b)
            return
        text = bytes(self._num_raw).decode("ascii", errors="strict")
        value = self._parse_number(text)
        self._num_raw.clear()
        self._emit_value(value)
        # The delimiter byte terminated the token; process it in the new
        # separator state (whitespace is ignored there).
        self._step_structural(b)

    @staticmethod
    def _parse_number(text: str) -> Any:
        if not _NUMBER_GRAMMAR.fullmatch(text):
            raise FrameParseError(f"invalid JSON number {text!r}")
        if "." not in text and "e" not in text and "E" not in text:
            # Arbitrary-precision integer, exactly as json.loads produces.
            return int(text)
        # Fractional/exponent numbers go through float, exactly as the stdlib
        # scanner does (overflow -> inf, which the weight validator rejects).
        return float(text)

    def _step_literal(self, b: int) -> None:
        if 0x61 <= b <= 0x7A:  # a-z
            self._lit_raw.append(b)
            return
        word = bytes(self._lit_raw).decode("ascii")
        self._lit_raw.clear()
        if word == "true":
            value: Any = True
        elif word == "false":
            value = False
        elif word == "null":
            value = None
        else:
            raise FrameParseError(f"invalid JSON literal {word!r}")
        self._emit_value(value)
        self._step_structural(b)
