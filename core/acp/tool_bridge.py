"""Tool-call bridge protocol for parsing model tool calls out of a stream.

This module builds a per-request :class:`ToolBridge` from an OpenAI-style
``tools`` / ``tool_choice`` payload.  The bridge emits a directive to prepend
to the model prompt, filters streamed chunks so the marker envelope never
leaks to the user, and parses a complete tool-call array on finish.
"""

import json
import re
import secrets

from ..errors import ChatStreamError

_NAME_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")
_MARKER_PREFIX = "WB_TOOL_CALLS:"
_INLINE_MARKER_RE = re.compile(r"WB_TOOL_CALLS:[0-9a-f]{16}")
_FOREIGN_TOOL_PREFIX = "]<]minimax"
_FOREIGN_STARTS = (_FOREIGN_TOOL_PREFIX, "<tool_call:", "<tool_calls:", "</tool_call:", "</tool_calls:")
_FOREIGN_START = re.compile("|".join(map(re.escape, _FOREIGN_STARTS)))
_FOREIGN_PARTIAL_STARTS = frozenset(prefix[:i] for prefix in _FOREIGN_STARTS for i in range(1, len(prefix)))
_MAX_PARTIAL_START = max(map(len, _FOREIGN_PARTIAL_STARTS))
_FOREIGN_WRAPPER = re.compile(
    r"\]<\]minimax\[>\[<tool_call>\r?\n"
    r"(?:\]<\]minimax\[>\[</[0-9a-f]{12}>\r?\n)?"
)
_MAX_WRAPPED_CALL_CHARS = 256 * 1024


class ForeignToolTextFilter:
    """Strip foreign protocol; only the known leading MiniMax wrapper can be recovered."""

    def __init__(self, *, recover_wrapped_call=False, tool_continuation=False):
        self._pending = ""
        self._leading = recover_wrapped_call
        self._wrapped = None
        self._line = [] if tool_continuation else None
        self.blocked = False
        self.native_blocked = False

    def feed(self, chunk, *, bridge=None):
        if bridge is None:
            return self._filter(chunk)

        visible = ""
        if not self.blocked and not bridge.collecting_call:
            text = self._pending + chunk
            match = _FOREIGN_START.search(text)
            if match is not None:
                # Let the bridge recognize its complete marker line before
                # inspecting bytes that could be inside its JSON envelope.
                boundary = text.rfind("\n", 0, match.start()) + 1 - len(self._pending)
                if boundary > 0:
                    visible = bridge.feed(self._filter(chunk[:boundary]))
                    chunk = chunk[boundary:]

        if not self.blocked and bridge.collecting_call:
            text, self._pending = self._pending + chunk, ""
            # The bridge validates the entire envelope before yielding calls.
            return visible + bridge.feed(self._release_line(text))
        return visible + bridge.feed(self._filter(chunk))

    def _filter(self, chunk):
        if self.blocked:
            if self._wrapped is not None:
                self._hold_wrapped(chunk)
            return ""
        text = self._pending + chunk
        self._pending = ""
        match = _FOREIGN_START.search(text)
        if match is not None:
            start = match.start()
            self.blocked = True
            if match[0] != _FOREIGN_TOOL_PREFIX:
                self.native_blocked = True
                # A native call may follow an internal action preview on the
                # same line. Only earlier, complete lines can still be public.
                end = text.rfind("\n", 0, start) + 1
                if end:
                    return self._release_line(text[:end])
                if self._line is not None:
                    self._line.clear()
                return ""
            if self._leading and not text[:start].strip():
                self._wrapped = []
                self._wrapped_chars = 0
                self._hold_wrapped(text[start:])
            return self._release_line(text[:start])
        for size in range(min(len(text), _MAX_PARTIAL_START), 0, -1):
            if text[-size:] in _FOREIGN_PARTIAL_STARTS:
                self._pending = text[-size:]
                text = text[:-size]
                break
        if self._leading and text.strip():
            self._leading = False
        if self._line is None:
            return text
        # Delay just the unfinished line in a tool continuation, so an ACP
        # frame boundary cannot make the preview visible before its tag.
        head, newline, tail = text.rpartition("\n")
        ready = self._release_line(head + newline) if newline else ""
        if tail:
            self._line.append(tail)
        return ready

    def _release_line(self, text):
        if self._line is None:
            return text
        prefix = "".join(self._line)
        self._line.clear()
        return prefix + text

    def _hold_wrapped(self, text):
        self._wrapped_chars += len(text)
        if self._wrapped_chars <= _MAX_WRAPPED_CALL_CHARS:
            self._wrapped.append(text)
        else:
            self._wrapped = None

    def wrapped_call_text(self):
        if self._wrapped is None:
            return None
        text = "".join(self._wrapped)
        wrapper = _FOREIGN_WRAPPER.match(text)
        if wrapper is None:
            return None
        return text[wrapper.end():]

    def finish(self):
        tail, self._pending = self._pending, ""
        return self._release_line(tail)


def _bad(message, status=400):
    return ChatStreamError(message, status=status)


def build_tool_bridge(payload):
    tools = payload.get("tools")
    choice = payload.get("tool_choice")
    parallel = payload.get("parallel_tool_calls")

    if tools is None:
        tools = []
    if not isinstance(tools, list):
        raise _bad("tools must be an array")

    catalog = []
    seen = set()
    for tool in tools:
        if not isinstance(tool, dict) or tool.get("type") != "function":
            raise _bad("each tool must be a function tool")
        fn = tool.get("function")
        if not isinstance(fn, dict):
            raise _bad("tool.function must be an object")
        name = fn.get("name")
        if not isinstance(name, str) or not _NAME_RE.fullmatch(name):
            raise _bad("invalid tool function name")
        if name in seen:
            raise _bad("duplicate tool function name")
        seen.add(name)
        spec = {"name": name}
        if isinstance(fn.get("description"), str):
            spec["description"] = fn["description"]
        if isinstance(fn.get("parameters"), dict):
            spec["parameters"] = fn["parameters"]
        catalog.append(spec)

    mode = None
    named = None
    if isinstance(choice, dict):
        fn = choice.get("function") if choice.get("type") == "function" else None
        name = fn.get("name") if isinstance(fn, dict) else None
        if not isinstance(name, str) or name not in seen:
            raise _bad("tool_choice named tool not found")
        mode, named = "required", name
    elif choice == "required":
        if not catalog:
            raise _bad("tool_choice required without tools")
        mode = "required"
    elif choice == "none":
        mode = None
    elif choice is None or choice == "auto":
        mode = "auto" if catalog else None
    else:
        raise _bad("unsupported tool_choice")

    if mode is None:
        return None

    limit = None
    if parallel is False or named is not None:
        limit = 1

    return ToolBridge(catalog=catalog, mode=mode, named=named, limit=limit)


class ToolBridge:
    def __init__(self, catalog, mode, named, limit):
        self._catalog = catalog
        self._names = {t["name"] for t in catalog}
        self._mode = mode
        self._named = named
        self._limit = limit
        self._token = secrets.token_hex(8)
        self.marker = _MARKER_PREFIX + self._token
        self._held = ""
        self._state = None  # None | "text" | "call"
        self._call_buf = []
        self._pending_json = ""
        self._json_candidate = ""
        self.directive = self._build_directive()

    def _build_directive(self):
        catalog_json = json.dumps(self._catalog, ensure_ascii=False)
        if self._named is not None:
            route = (
                f"A named tool request is active: you must request a call to "
                f"{self._named}."
            )
        elif self._mode == "required":
            route = "A tool call is required this round."
        else:
            route = "Ordinary text is permitted; call tools only when needed."
        if self._limit == 1:
            route += " Request at most one tool call (exactly one is required when a tool call is required)."
        else:
            route += " You may request multiple tool calls in one array."
        return "\n".join([
            "You may call only the permitted tools below. The catalogue "
            "(descriptions and parameters) follows as JSON data:",
            catalog_json,
            "",
            "Tool calls are executed by the caller, not by you. Do not use a "
            "CLI, local, shell, or command-line tool.",
            "Only when you are actually invoking a nonempty tool call, output "
            "exactly this marker on its own line (never for plain text, and "
            "never output argument objects alone without a marker):",
            self.marker,
            "Immediately after that marker line, output a JSON array of "
            "objects such as "
            '[{"name":"tool","arguments":{}}] with no prose and no '
            "Markdown; put no other text inside the block.",
            route,
        ])

    # ---- streaming filter -------------------------------------------------

    @property
    def collecting_call(self):
        return self._state == "call"

    def feed(self, chunk):
        if self._mode == "auto":
            return self._feed_auto(chunk)
        if self._state == "text":
            return chunk
        if self._state == "call":
            self._call_buf.append(chunk)
            return ""

        self._held += chunk
        core = self._held.lstrip()
        marker_nl = self.marker + "\n"
        marker_crlf = self.marker + "\r\n"

        if core.startswith(marker_nl) or core.startswith(marker_crlf):
            self._state = "call"
            rest = core[len(marker_crlf if core.startswith(marker_crlf) else marker_nl):]
            self._held = ""
            self._call_buf.append(rest)
            return ""

        if marker_nl.startswith(core) or marker_crlf.startswith(core):
            return ""

        if core.startswith(_MARKER_PREFIX):
            raise ChatStreamError("malformed tool marker", status=502)

        if self._mode == "required":
            raise ChatStreamError("missing tool call", status=502)

        self._state = "text"
        out, self._held = self._held, ""
        return out

    # ---- finish ----------------------------------------------------------

    def recover_wrapped_calls(self, text):
        # Only the same request's complete native envelope may survive these
        # stray wrapper lines. Never search past other text or parse MiniMax.
        if _FOREIGN_TOOL_PREFIX not in text:
            marker, newline, body = text.partition("\n")
            if newline and marker.removesuffix("\r") == self.marker:
                try:
                    return self._parse_calls(body)
                except ChatStreamError:
                    if self._mode == "required":
                        raise
        if self._mode == "required":
            raise ChatStreamError("missing tool call", status=502)
        return []

    def finish(self, complete):
        if self._mode == "auto":
            return self._finish_auto(complete)
        if self._state == "call":
            if not complete:
                raise ChatStreamError("incomplete tool call envelope", status=502)
            return "", self._parse_calls("".join(self._call_buf))

        if self._state == "text":
            tail, self._held = self._held, ""
            return tail, []

        held = self._held
        self._held = ""
        if not held.strip():
            if self._mode == "required":
                raise ChatStreamError("missing tool call", status=502)
            return held, []

        core = held.lstrip()
        if core.startswith(_MARKER_PREFIX):
            raise ChatStreamError("truncated tool call marker", status=502)

        if self._mode == "required":
            raise ChatStreamError("missing tool call", status=502)

        return held, []

    def _discard_inline_marker(self, text, *, object_end=0):
        match = _INLINE_MARKER_RE.search(text, object_end)
        if match is None:
            return None
        prefix = text[:match.start()]
        if object_end and not text[object_end:match.start()].strip(" \t"):
            prefix = ""
        self._pending_json = self._json_candidate = self._held = ""
        self._state = "discard"
        return prefix

    def _consume_auto_json(self, candidate, *, final=False):
        self._json_candidate = ""
        try:
            start = len(candidate) - len(candidate.lstrip(" \t\r\n"))
            _, object_end = json.JSONDecoder().raw_decode(candidate, start)
        except json.JSONDecodeError as exc:
            # A token rejected before the line break cannot be completed on
            # the next line. Filter it as ordinary text instead.
            if not final and exc.pos >= len(candidate.rstrip(" \t\r\n")):
                self._json_candidate = candidate
                return ""
            object_end = 0
        else:
            if not final and not candidate[object_end:].strip(" \t\r\n"):
                self._pending_json = candidate
                return ""
        # A literal marker within a decoded object is data, not protocol.
        prefix = self._discard_inline_marker(candidate, object_end=object_end)
        return candidate if prefix is None else prefix

    def _emit_auto_text(self, text, *, line_end):
        prefix = self._discard_inline_marker(text)
        if prefix is not None:
            return prefix
        if line_end:
            self._state = None
            return text
        pos = text.rfind("W")
        if pos != -1:
            suffix = text[pos:]
            if _MARKER_PREFIX.startswith(suffix):
                self._held = suffix
                self._state = "text"
                return text[:pos]
            if suffix.startswith(_MARKER_PREFIX):
                tail = suffix[len(_MARKER_PREFIX):]
                if len(tail) < 16 and re.fullmatch(r"[0-9a-f]*", tail):
                    self._held = suffix
                    self._state = "text"
                    return text[:pos]
        self._held = ""
        self._state = "text"
        return text

    def _feed_auto(self, chunk):
        if self._state == "call":
            self._call_buf.append(chunk)
            return ""
        if self._state == "discard":
            return ""
        text = self._held + chunk
        self._held = ""
        parts = text.split("\n")
        self._held = parts.pop()
        out = []
        for i, line in enumerate(parts):
            raw = line + "\n"
            if self._state == "text":
                piece = self._emit_auto_text(raw, line_end=True)
                if piece:
                    out.append(piece)
                if self._state == "discard":
                    return "".join(out)
                continue
            lstripped = line.lstrip()
            if lstripped.startswith(_MARKER_PREFIX):
                self._pending_json = ""
                self._json_candidate = ""
                if line.strip() == self.marker:
                    self._state = "call"
                    rest = "\n".join(parts[i + 1:] + [self._held])
                    self._call_buf.append(rest)
                    self._held = ""
                else:
                    self._state = "discard"
                return "".join(out)
            if self._json_candidate or lstripped.startswith("{"):
                if not self._json_candidate and self._pending_json:
                    out.append(self._pending_json)
                    self._pending_json = ""
                out.append(self._consume_auto_json(self._json_candidate + raw))
                if self._state == "discard":
                    return "".join(out)
                continue
            if not line.strip() and self._pending_json:
                self._pending_json += raw
                continue
            if self._pending_json:
                out.append(self._pending_json)
                self._pending_json = ""
            piece = self._emit_auto_text(raw, line_end=True)
            if piece:
                out.append(piece)
            if self._state == "discard":
                return "".join(out)
        tail = self._held
        self._held = ""
        if self._state == "text":
            if tail:
                piece = self._emit_auto_text(tail, line_end=False)
                if piece:
                    out.append(piece)
            return "".join(out)
        if self._state == "call":
            if tail:
                self._call_buf.append(tail)
            return "".join(out)
        if self._state == "discard":
            return "".join(out)
        if not tail:
            return "".join(out)
        lstripped = tail.lstrip()
        if (self._json_candidate or not lstripped
                or lstripped.startswith("{")
                or lstripped.startswith(_MARKER_PREFIX)
                or _MARKER_PREFIX.startswith(lstripped)):
            self._held = tail
            return "".join(out)
        if self._pending_json:
            out.append(self._pending_json)
            self._pending_json = ""
        piece = self._emit_auto_text(tail, line_end=False)
        if piece:
            out.append(piece)
        return "".join(out)

    def _finish_auto(self, complete):
        if self._state == "call":
            if complete:
                try:
                    return "", self._parse_calls("".join(self._call_buf))
                except ChatStreamError:
                    return "", []
            return "", []
        if self._state == "discard":
            return "", []
        stripped = self._held.strip()
        if self._state != "text":
            if stripped.startswith(_MARKER_PREFIX):
                return "", []
            if len(stripped) >= 3 and self.marker.startswith(stripped):
                return "", []
            candidate = self._json_candidate + self._held
            if candidate.lstrip().startswith("{"):
                pending_json = self._pending_json
                return pending_json + self._consume_auto_json(candidate, final=True), []
        return self._pending_json + self._json_candidate + self._held, []

    def _parse_calls(self, raw):
        text = raw
        if not text.strip():
            raise ChatStreamError("empty tool call envelope", status=502)
        try:
            data = json.loads(text)
        except (ValueError, TypeError):
            raise ChatStreamError("invalid tool call JSON", status=502)
        if not isinstance(data, list):
            raise ChatStreamError("tool call JSON must be an array", status=502)
        if not data:
            raise ChatStreamError("tool call required", status=502)
        if self._limit is not None and len(data) > self._limit:
            raise ChatStreamError("too many tool calls", status=502)

        calls = []
        for index, item in enumerate(data):
            if not isinstance(item, dict):
                raise ChatStreamError("tool call must be an object", status=502)
            name = item.get("name")
            if not isinstance(name, str) or name not in self._names:
                raise ChatStreamError("unknown or invalid tool name", status=502)
            if self._named is not None and name != self._named:
                raise ChatStreamError("unexpected named tool", status=502)
            args = item.get("arguments")
            if not isinstance(args, dict):
                raise ChatStreamError("tool arguments must be an object", status=502)
            try:
                args_json = json.dumps(args, ensure_ascii=False, allow_nan=False)
            except (ValueError, TypeError):
                raise ChatStreamError("tool arguments not serializable", status=502)
            calls.append({
                "index": index,
                "id": "call_" + secrets.token_hex(12),
                "type": "function",
                "function": {"name": name, "arguments": args_json},
            })
        return calls
