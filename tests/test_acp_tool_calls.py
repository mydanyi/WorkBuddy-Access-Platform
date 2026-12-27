"""Contract tests for tool-call bridging in :mod:`core.acp.backend`.

Re-derived marker contract (independent of production):
``WB_TOOL_CALLS:<16 lowercase hex>\\n`` + JSON array of ``{name, arguments}``.
"""

from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path

import aiohttp

_HERE = Path(__file__).resolve()
_SOURCE_ROOT = _HERE.parents[2]
if str(_SOURCE_ROOT) not in sys.path:
    sys.path.insert(0, str(_SOURCE_ROOT))

from astrbot_plugin_workbuddy.core.acp.backend import AcpChatBackend  # noqa: E402
from astrbot_plugin_workbuddy.core.chat import aggregate_chunks  # noqa: E402
from astrbot_plugin_workbuddy.core.errors import ChatStreamError  # noqa: E402
from astrbot_plugin_workbuddy.core.gateway import Gateway  # noqa: E402
from astrbot_plugin_workbuddy.core.limits import ConcurrencyGate  # noqa: E402

_MARKER_RE = re.compile(r"WB_TOOL_CALLS:([0-9a-f]{16})\n")

_SEARCH_MEMES_SCHEMA = {
    "type": "function",
    "function": {
        "name": "search_memes",
        "description": "Search the meme pool for an image matching the query.",
        "parameters": {
            "type": "object",
            "properties": {"query": {"type": "string"}},
            "required": ["query"],
        },
    },
}

_SEND_MEME_SCHEMA = {
    "type": "function",
    "function": {
        "name": "send_meme",
        "description": "Send a previously found meme to the current chat.",
        "parameters": {
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"],
        },
    },
}


def _tool_call_deltas(chunks):
    out = []
    for chunk in chunks:
        for choice in chunk.get("choices") or []:
            delta = choice.get("delta") or {}
            for call in delta.get("tool_calls") or []:
                out.append(call)
    return out


def _text_of(chunks):
    return "".join(
        (choice.get("delta") or {}).get("content") or ""
        for chunk in chunks
        for choice in chunk.get("choices") or []
    )


def _finish_of(chunks):
    finishes = [
        choice.get("finish_reason")
        for chunk in chunks
        for choice in chunk.get("choices") or []
        if choice.get("finish_reason")
    ]
    return finishes[-1] if finishes else None


class _FakeAcpClient:
    """Yields normalised ``prompt_once()`` updates (text/thought/done)."""

    def __init__(self, responder):
        self._responder = responder
        self.prompts: list[str] = []

    def prompt_once(self, text, *, timeout=None):
        self.prompts.append(text)

        async def _gen():
            for update in self._responder(text):
                yield update

        return _gen()


def _split_marker_responder(tool_name, arguments):
    """Emit a marker-derived tool call split across deltas.

    Re-derives the nonce from the *actual* prompt; if absent, falls back to
    a plain reply (baseline red path, no setup errors).
    """

    def _responder(prompt):
        match = _MARKER_RE.search(prompt)
        if match is None:
            return [
                {"kind": "text", "text": "plain reply"},
                {"kind": "done", "stop_reason": "end_turn"},
            ]
        nonce = match.group(1)
        body = json.dumps(
            [{"name": tool_name, "arguments": arguments}],
            separators=(",", ":"),
            ensure_ascii=False,
        )
        full = "WB_TOOL_CALLS:" + nonce + "\n" + body
        cut1, cut2 = 6, 16
        return [
            {"kind": "text", "text": full[:cut1]},
            {"kind": "text", "text": full[cut1:cut2]},
            {"kind": "text", "text": full[cut2:]},
            {"kind": "done", "stop_reason": "end_turn"},
        ]

    return _responder


def _plain_responder(text_value):
    def _responder(_prompt):
        return [
            {"kind": "text", "text": text_value},
            {"kind": "done", "stop_reason": "end_turn"},
        ]

    return _responder


class _Base(unittest.IsolatedAsyncioTestCase):
    def _make_backend(self, responder, *, model="glm-5.2"):
        self.fake = _FakeAcpClient(responder)
        return AcpChatBackend(
            self.fake,
            model=model,
            limits=ConcurrencyGate(concurrency=4, rpm=10),
            prompt_timeout=3.0,
        )

    async def _drain(self, backend, payload):
        return [chunk async for chunk in backend.stream(payload)]

    def _payload(self, *, messages=None, tools=None, tool_choice=None):
        payload = {
            "model": "glm-5.2",
            "messages": messages
            if messages is not None
            else [{"role": "user", "content": "find a cat meme"}],
        }
        if tools is not None:
            payload["tools"] = tools
        if tool_choice is not None:
            payload["tool_choice"] = tool_choice
        return payload


class RequiredToolTests(_Base):
    async def test_required_streams_structured_call_and_aggregates(self):
        args = {"query": "sad cat"}
        backend = self._make_backend(
            _split_marker_responder("search_memes", args)
        )
        payload = self._payload(
            tools=[_SEARCH_MEMES_SCHEMA], tool_choice="required"
        )

        # Schema and marker instruction must reach the model.
        prompt_seen = {}

        calls = None
        chunks = await self._drain(backend, payload)
        prompt_seen["p"] = self.fake.prompts[0]

        calls = _tool_call_deltas(chunks)
        self.assertTrue(calls, "expected tool_calls deltas")
        call = calls[0]
        self.assertIsInstance(call["index"], int)
        self.assertRegex(call["id"], r"^call_[0-9a-f]+$")
        self.assertEqual(call["type"], "function")
        self.assertEqual(call["function"]["name"], "search_memes")
        self.assertEqual(json.loads(call["function"]["arguments"]), args)
        self.assertEqual(_finish_of(chunks), "tool_calls")
        self.assertEqual(_text_of(chunks), "")

        prompt = prompt_seen["p"]
        self.assertIn("search_memes", prompt)
        self.assertIn("query", prompt)
        self.assertRegex(prompt, r"WB_TOOL_CALLS:[0-9a-f]{16}")

        completion = aggregate_chunks(chunks, payload)
        self.assertEqual(completion["choices"][0]["finish_reason"], "tool_calls")
        msg = completion["choices"][0]["message"]
        self.assertIn(msg.get("content"), (None, ""))
        out = msg["tool_calls"][0]
        self.assertEqual(out["function"]["name"], "search_memes")
        self.assertEqual(json.loads(out["function"]["arguments"]), args)
        self.assertRegex(out["id"], r"^call_[0-9a-f]+$")

    async def test_unknown_tool_under_required_is_chat_stream_error(self):
        backend = self._make_backend(
            _split_marker_responder("send_meme", {"id": "42"})
        )
        payload = self._payload(
            tools=[_SEARCH_MEMES_SCHEMA], tool_choice="required"
        )
        collected = []
        with self.assertRaises(ChatStreamError):
            async for chunk in backend.stream(payload):
                collected.append(chunk)
        for chunk in collected:
            for choice in chunk.get("choices") or []:
                delta = choice.get("delta") or {}
                text = delta.get("content") or ""
                self.assertNotIn("WB_TOOL_CALLS", text)
                self.assertNotIn('"send_meme"', text)
                self.assertNotIn("tool_calls", delta)

    async def test_required_plain_reply_is_chat_stream_error(self):
        backend = self._make_backend(_plain_responder("no"))
        payload = self._payload(
            tools=[_SEARCH_MEMES_SCHEMA], tool_choice="required"
        )
        with self.assertRaises(ChatStreamError):
            await self._drain(backend, payload)

    async def test_auto_streams_text_without_executing_tool(self):
        backend = self._make_backend(_plain_responder("here is a cat meme list"))
        payload = self._payload(
            tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto"
        )
        chunks = await self._drain(backend, payload)
        self.assertEqual(_text_of(chunks), "here is a cat meme list")
        self.assertFalse(_tool_call_deltas(chunks))
        self.assertEqual(_finish_of(chunks), "stop")

    async def test_named_tool_choice_only_permits_named_function(self):
        # Model tries to call send_meme while tool_choice names search_memes.
        backend = self._make_backend(
            _split_marker_responder("send_meme", {"id": "x"})
        )
        payload = self._payload(
            tools=[_SEARCH_MEMES_SCHEMA, _SEND_MEME_SCHEMA],
            tool_choice={"type": "function", "function": {"name": "search_memes"}},
        )
        with self.assertRaises(ChatStreamError):
            await self._drain(backend, payload)


    async def test_auto_leaks_prose_before_protocol_envelope(self):
        # Screenshot reproduction: prose first, then a protocol envelope.
        # Old implementation permanently entered text state on prose and leaked
        # the marker/JSON body verbatim.
        args = {"query": "sad cat"}
        payload = self._payload(
            tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto"
        )

        # Interleave: prose, then marker envelope split across chunks.

        # Replace fake with a prose+marker responder in one stream.
        def _prose_then_marker(prompt):
            match = _MARKER_RE.search(prompt)
            if match is None:
                return [
                    {"kind": "text", "text": "plain reply"},
                    {"kind": "done", "stop_reason": "end_turn"},
                ]
            nonce = match.group(1)
            body = json.dumps(
                [{"name": "search_memes", "arguments": args}],
                separators=(",", ":"),
                ensure_ascii=False,
            )
            full = (
                "here is a cat meme list\n\n"
                + '{"meme_id":""}\n'
                + "WB_TOOL_CALLS:"
                + nonce
                + "\n"
                + body
            )
            return [
                {"kind": "text", "text": full[:15]},
                {"kind": "text", "text": full[15:40]},
                {"kind": "text", "text": full[40:70]},
                {"kind": "text", "text": full[70:]},
                {"kind": "done", "stop_reason": "end_turn"},
            ]

        backend = self._make_backend(_prose_then_marker)
        chunks = await self._drain(backend, payload)
        text = _text_of(chunks)
        calls = _tool_call_deltas(chunks)

        self.assertNotIn("WB_TOOL_CALLS", text)
        self.assertNotIn('{"meme_id"', text)
        self.assertIn("here is a cat meme list", text)
        self.assertTrue(calls, "expected structured tool_calls in auto mode")
        self.assertEqual(calls[0]["function"]["name"], "search_memes")
        self.assertEqual(json.loads(calls[0]["function"]["arguments"]), args)

    async def test_auto_discards_malformed_marker_after_prose(self):
        def _responder(prompt):
            return [
                {"kind": "text", "text": "hi there\n\nWB_TOOL_CALLS:deadbeefdeadbeef\nnot json"},
                {"kind": "done", "stop_reason": "end_turn"},
            ]

        backend = self._make_backend(_responder)
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        chunks = await self._drain(backend, payload)
        text = _text_of(chunks)
        self.assertNotIn("WB_TOOL_CALLS", text)
        self.assertNotIn("deadbeef", text)
        self.assertNotIn("not json", text)
        self.assertIn("hi there", text)
        self.assertFalse(_tool_call_deltas(chunks))

    async def test_auto_empty_array_envelope_is_no_call(self):
        def _responder(prompt):
            match = _MARKER_RE.search(prompt)
            if match is None:
                return [
                    {"kind": "text", "text": "plain reply"},
                    {"kind": "done", "stop_reason": "end_turn"},
                ]
            nonce = match.group(1)
            return [
                {"kind": "text", "text": "done thinking\n\nWB_TOOL_CALLS:" + nonce + "\n[]"},
                {"kind": "done", "stop_reason": "end_turn"},
            ]

        backend = self._make_backend(_responder)
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        chunks = await self._drain(backend, payload)
        text = _text_of(chunks)
        self.assertIn("done thinking", text)
        self.assertNotIn("WB_TOOL_CALLS", text)
        self.assertNotIn("[]", text)
        self.assertFalse(_tool_call_deltas(chunks))

    async def test_auto_preserves_standalone_user_json(self):
        obj = '{"meme_id":""}'
        backend = self._make_backend(_plain_responder("see:\n" + obj + "\nend"))
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        chunks = await self._drain(backend, payload)
        self.assertEqual(_text_of(chunks), "see:\n" + obj + "\nend")
        self.assertFalse(_tool_call_deltas(chunks))

    async def test_auto_detects_marker_across_arbitrary_splits_crlf(self):
        def _responder(prompt):
            match = _MARKER_RE.search(prompt)
            if match is None:
                return [
                    {"kind": "text", "text": "plain reply"},
                    {"kind": "done", "stop_reason": "end_turn"},
                ]
            nonce = match.group(1)
            body = '[{"name":"search_memes","arguments":{"query":"x"}}]'
            full = "intro\r\n\r\nWB_TOOL_CALLS:" + nonce + "\r\n" + body
            # one-char-at-a-time split
            parts = [{"kind": "text", "text": ch} for ch in full]
            parts.append({"kind": "done", "stop_reason": "end_turn"})
            return parts

        backend = self._make_backend(_responder)
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        chunks = await self._drain(backend, payload)
        text = _text_of(chunks)
        calls = _tool_call_deltas(chunks)
        self.assertNotIn("WB_TOOL_CALLS", text)
        self.assertIn("intro", text)
        self.assertTrue(calls)
        self.assertEqual(calls[0]["function"]["name"], "search_memes")


    async def test_auto_inline_marker_after_prose_is_not_executed(self):
        # Real providers sometimes append the exact marker + JSON array
        # immediately after ordinary prose on the SAME line.
        args = {"query": "sad cat"}
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        prose = "这是一只猫 here is a cat meme list"

        def _responder(prompt):
            match = _MARKER_RE.search(prompt)
            if match is None:
                return [{"kind": "text", "text": "plain reply"},
                        {"kind": "done", "stop_reason": "end_turn"}]
            nonce = match.group(1)
            body = json.dumps([{"name": "search_memes", "arguments": args}],
                              separators=(",", ":"), ensure_ascii=False)
            full = prose + "WB_TOOL_CALLS:" + nonce + "\n" + body
            parts = [{"kind": "text", "text": ch} for ch in full]
            parts.append({"kind": "done", "stop_reason": "end_turn"})
            return parts

        backend = self._make_backend(_responder)
        chunks = await self._drain(backend, payload)
        text = _text_of(chunks)
        self.assertEqual(text, prose)
        self.assertNotIn("WB_TOOL_CALLS", text)
        self.assertNotIn('"search_memes"', text)
        self.assertFalse(_tool_call_deltas(chunks))
        self.assertEqual(_finish_of(chunks), "stop")

    async def test_auto_multiline_json_before_marker_discarded(self):
        # Pretty-printed argument-shaped JSON (literal newlines) precedes a
        # standalone marker emitting []; only intro text survives.
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        intro = "intro"
        obj = '{\n  "meme_id": ""\n}'

        def _responder(prompt):
            match = _MARKER_RE.search(prompt)
            if match is None:
                return [{"kind": "text", "text": "plain reply"},
                        {"kind": "done", "stop_reason": "end_turn"}]
            nonce = match.group(1)
            full = intro + "\n" + obj + "\nWB_TOOL_CALLS:" + nonce + "\n[]"
            parts = [{"kind": "text", "text": full[i:i + 7]}
                     for i in range(0, len(full), 7)]
            parts.append({"kind": "done", "stop_reason": "end_turn"})
            return parts

        backend = self._make_backend(_responder)
        chunks = await self._drain(backend, payload)
        text = _text_of(chunks)
        self.assertIn(intro, text)
        self.assertNotIn('"meme_id"', text)
        self.assertNotIn("[]", text)
        self.assertFalse(_tool_call_deltas(chunks))

    async def test_auto_inline_marker_does_not_expose_buffered_arguments(self):
        for obj in ('{"meme_id":""}', '{\n  "meme_id": ""\n}'):
            for suffix in ('', '\n[{"name":"search_memes","arguments":{"query":"cat"}}]'):
                for size in (1, 4096):
                    with self.subTest(obj=obj, suffix=bool(suffix), chunk_size=size):
                        def respond(prompt):
                            marker = _MARKER_RE.search(prompt)[0]
                            text = "Intro.\n" + obj + marker + suffix
                            return [{"kind": "text", "text": text[i:i + size]}
                                    for i in range(0, len(text), size)] + [
                                {"kind": "done", "stop_reason": "end_turn"}
                            ]

                        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
                        chunks = await self._drain(self._make_backend(respond), payload)
                        self.assertEqual(_text_of(chunks), "Intro.\n")
                        self.assertFalse(_tool_call_deltas(chunks))

    async def test_invalid_json_like_prose_survives_a_later_standalone_tool_call(self):
        text = 'Intro.\n{not JSON}\nAn explanation.\n'
        for size in (1, 4096):
            with self.subTest(chunk_size=size):
                def respond(prompt):
                    marker = _MARKER_RE.search(prompt)[0]
                    full = text + marker + '\n[{"name":"search_memes","arguments":{"query":"cat"}}]'
                    return [{"kind": "text", "text": full[i:i + size]}
                            for i in range(0, len(full), size)] + [
                        {"kind": "done", "stop_reason": "end_turn"}
                    ]

                payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
                chunks = await self._drain(self._make_backend(respond), payload)
                self.assertEqual(_text_of(chunks), text)
                self.assertEqual([c["function"]["name"] for c in _tool_call_deltas(chunks)], ["search_memes"])
                self.assertEqual(_finish_of(chunks), "tool_calls")

    async def test_auto_hides_inline_marker_after_invalid_json_like_text(self):
        for prose in ("{not JSON} ", '{\n  "value": missing '):
            await self._assert_auto_filters_json_line(prose, prose)

    async def test_auto_preserves_a_json_object_before_an_inline_marker_in_prose(self):
        prose = '{"example":"WB_TOOL_CALLS:0123456789abcdef"} and then '
        await self._assert_auto_filters_json_line(prose, prose)

    async def _assert_auto_filters_json_line(self, before_marker, expected):
        for ending in ("", '\n[{"name":"search_memes","arguments":{"query":"cat"}}]'):
            for size in (1, 4096):
                with self.subTest(prefix=before_marker, newline=bool(ending), chunk_size=size):
                    def respond(prompt):
                        marker = _MARKER_RE.search(prompt).group().rstrip("\n")
                        text = "Intro.\n" + before_marker + marker + ending
                        return [{"kind": "text", "text": text[i:i + size]}
                                for i in range(0, len(text), size)] + [
                            {"kind": "done", "stop_reason": "end_turn"}
                        ]

                    payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
                    chunks = await self._drain(self._make_backend(respond), payload)
                    self.assertEqual(_text_of(chunks), "Intro.\n" + expected)
                    self.assertFalse(_tool_call_deltas(chunks))

    async def test_auto_multiline_object_without_marker_preserved(self):
        # A real multiline object without a marker must survive EXACTLY,
        # including whitespace and following prose.
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        full = 'note\n{\n  "meme_id": "x",\n  "n": 1\n}\ntail text'
        backend = self._make_backend(_plain_responder(full))
        chunks = await self._drain(backend, payload)
        self.assertEqual(_text_of(chunks), full)
        self.assertFalse(_tool_call_deltas(chunks))

    async def test_auto_preserves_marker_like_values_inside_json(self):
        for output in (
            '{"example":"WB_TOOL_CALLS:0123456789abcdef"}',
            '{\n  "example":"WB_TOOL_CALLS:0123456789abcdef",\n  "literal":true\n}\n',
        ):
            with self.subTest(output=output):
                payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
                chunks = await self._drain(self._make_backend(_plain_responder(output)), payload)
                self.assertEqual(_text_of(chunks), output)
                self.assertFalse(_tool_call_deltas(chunks))

    async def test_auto_trailing_wb_prefix_preserved_in_final_chunk(self):
        # Ordinary prose ending with literal "WB_" in a separate final chunk
        # must keep those exact bytes (nonempty prose already emitted).
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")

        def _responder(_prompt):
            return [{"kind": "text", "text": "ordinary line without the marker yet "},
                    {"kind": "text", "text": "WB_"},
                    {"kind": "done", "stop_reason": "end_turn"}]

        backend = self._make_backend(_responder)
        chunks = await self._drain(backend, payload)
        text = _text_of(chunks)
        self.assertTrue(text.endswith("WB_"))
        self.assertEqual(text, "ordinary line without the marker yet WB_")
        self.assertNotIn("WB_TOOL_CALLS", text)
        self.assertFalse(_tool_call_deltas(chunks))
        self.assertEqual(_finish_of(chunks), "stop")


class ForeignToolProtocolTests(_Base):
    WRAPPER = "]<]minimax[>[<tool_call>\n"
    EXTRA_CLOSE = "]<]minimax[>[</0123456789ab>\n"
    ENVELOPE = (
        ']<]minimax[>[<tool_call>]<]minimax[>[<invoke name="search_memes'
        ']<]minimax[>[</name>{"query":"cat"}]<]minimax[>[</invoke>'
        ']<]minimax[>[</tool_call>'
    )

    async def test_foreign_tool_envelope_never_reaches_stream_or_completion(self):
        prefix = "我看看。"
        for choice in (None, "auto", "none"):
            with self.subTest(choice=choice):
                payload = self._payload(
                    tools=[_SEARCH_MEMES_SCHEMA] if choice else None, tool_choice=choice
                )

                def respond(_prompt):
                    return [
                        {"kind": "text", "text": part}
                        for part in [prefix, *self.ENVELOPE]
                    ] + [{"kind": "done", "stop_reason": "end_turn"}]

                chunks = await self._drain(self._make_backend(respond), payload)
                self.assertEqual(_text_of(chunks), prefix)
                self.assertFalse(_tool_call_deltas(chunks))
                choice_out = aggregate_chunks(chunks, payload)["choices"][0]
                self.assertEqual(choice_out["message"]["content"], prefix)
                self.assertEqual(choice_out["finish_reason"], "stop")

    async def _assert_no_answer_fails(self, responder, payload):
        chunks = []
        with self.assertRaises(ChatStreamError) as failure:
            async for chunk in self._make_backend(responder).stream(payload):
                chunks.append(chunk)
        self.assertEqual(failure.exception.status, 502)
        self.assertEqual(_text_of(chunks).strip(), "")
        self.assertFalse(_tool_call_deltas(chunks))
        self.assertIsNone(_finish_of(chunks))
        return chunks

    async def test_native_tool_envelope_without_an_answer_is_an_error(self):
        for choice in (None, "auto", "none"):
            with self.subTest(choice=choice):
                payload = self._payload(
                    tools=[_SEARCH_MEMES_SCHEMA] if choice else None, tool_choice=choice
                )
                await self._assert_no_answer_fails(_plain_responder(self.ENVELOPE), payload)

    @staticmethod
    def _after_tool():
        return [
            {"role": "user", "content": "Where did that phrase come from?"},
            {"role": "assistant", "content": None, "tool_calls": [{
                "id": "call_1", "type": "function",
                "function": {"name": "search_memes", "arguments": '{"query":"cat"}'},
            }]},
            {"role": "tool", "tool_call_id": "call_1", "content": "An older entry has it."},
        ]

    @staticmethod
    def _native_continuation(prompt, *, size=3, prefix=""):
        preamble = "I'll check the actual images and the quoted message to pin down where that came from."
        tags = "<tool_calls:012345ab><tool_call:012345ab>"
        marker = _MARKER_RE.search(prompt)
        call = (marker[0] if marker else "WB_TOOL_CALLS:0123456789abcdef\n") + '[{"name":"search_memes","arguments":{"query":"not a second call"}}]'
        text = preamble + tags + call
        return ([{"kind": "text", "text": prefix}] if prefix else []) + [
            {"kind": "text", "text": text[i:i + size]} for i in range(0, len(text), size)
        ] + [{"kind": "done", "stop_reason": "end_turn"}]

    async def test_native_continuation_is_neither_prose_nor_a_second_call(self):
        for choice in ("auto", "none"):
            for size in (1, 3, 4096):
                with self.subTest(choice=choice, size=size):
                    payload = self._payload(messages=self._after_tool(), tools=[_SEARCH_MEMES_SCHEMA], tool_choice=choice)
                    await self._assert_no_answer_fails(lambda prompt: self._native_continuation(prompt, size=size), payload)

    async def test_native_tags_inside_valid_tool_arguments_are_preserved(self):
        arguments = {"query": 'literal "<tool_call:012345ab>" and </tool_calls:012345ab>'}
        for choice, messages in (("required", None), ("auto", self._after_tool())):
            for size in (1, 41, 4096):
                with self.subTest(choice=choice, size=size):
                    def respond(prompt):
                        marker = _MARKER_RE.search(prompt).group()
                        body = json.dumps([{"name": "search_memes", "arguments": arguments}])
                        text = marker + body
                        return [
                            {"kind": "text", "text": text[i:i + size]}
                            for i in range(0, len(text), size)
                        ] + [{"kind": "done", "stop_reason": "end_turn"}]

                    payload = self._payload(
                        messages=messages, tools=[_SEARCH_MEMES_SCHEMA], tool_choice=choice
                    )
                    chunks = await self._drain(self._make_backend(respond), payload)
                    self.assertEqual(_text_of(chunks), "")
                    result = aggregate_chunks(chunks, payload)["choices"][0]
                    self.assertEqual(result["finish_reason"], "tool_calls")
                    call, = result["message"]["tool_calls"]
                    self.assertEqual(call["function"]["name"], "search_memes")
                    self.assertEqual(json.loads(call["function"]["arguments"]), arguments)

    async def test_native_continuation_errors_in_both_http_transports(self):
        gateway = Gateway(self._make_backend(self._native_continuation), api_key="fixture", rpm=60)
        await gateway.start()
        self.addAsyncCleanup(gateway.stop)
        url = f"http://127.0.0.1:{gateway.bound_port}/v1/chat/completions"
        async with aiohttp.ClientSession(headers={"Authorization": "Bearer fixture"}) as session:
            for streaming in (False, True):
                with self.subTest(streaming=streaming):
                    payload = self._payload(messages=self._after_tool(), tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
                    async with session.post(url, json={**payload, "stream": streaming}) as response:
                        self.assertEqual(response.status, 502)
                        self.assertEqual((await response.json())["error"]["type"], "upstream_error")

    async def test_native_continuation_after_a_complete_line_aborts_the_sse(self):
        good_line = "I found the reference.\n"
        gateway = Gateway(self._make_backend(lambda p: self._native_continuation(p, prefix=good_line)),
                          api_key="fixture", rpm=60)
        await gateway.start()
        self.addAsyncCleanup(gateway.stop)
        url = f"http://127.0.0.1:{gateway.bound_port}/v1/chat/completions"
        payload = self._payload(messages=self._after_tool(), tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        async with aiohttp.ClientSession(headers={"Authorization": "Bearer fixture"}) as session:
            async with session.post(url, json={**payload, "stream": True}) as response:
                self.assertEqual(response.status, 200)
                events = [line[6:] for line in (await response.text()).splitlines() if line.startswith("data: ")]
        self.assertNotIn("[DONE]", events)
        frames = [json.loads(event) for event in events]
        self.assertEqual(_text_of(frames), good_line)
        self.assertEqual(frames[-1]["error"]["type"], "upstream_error")
        self.assertIsNone(_finish_of(frames))

    async def test_native_tag_without_a_bridge_does_not_reach_public_text(self):
        payload = self._payload()
        for tag in ("<tool_call:012345ab>", "<tool_calls:012345ab>", "</tool_call:012345ab>"):
            with self.subTest(tag=tag):
                await self._assert_no_answer_fails(_plain_responder(tag), payload)

    async def test_clean_continuation_still_supports_text_and_valid_second_tool(self):
        payload = self._payload(messages=self._after_tool(), tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        for text in ("这条是旧消息，不是你说的。", "普通 XML：<tool_call>示例</tool_call>"):
            chunks = await self._drain(self._make_backend(_plain_responder(text)), payload)
            self.assertEqual(_text_of(chunks), text)
            self.assertEqual(_finish_of(chunks), "stop")
        chunks = await self._drain(self._make_backend(_split_marker_responder("search_memes", {"query": "cat"})), payload)
        self.assertEqual([c["function"]["name"] for c in _tool_call_deltas(chunks)], ["search_memes"])
        self.assertEqual(_text_of(chunks), "")
        self.assertEqual(_finish_of(chunks), "tool_calls")

    async def test_unusable_tool_output_is_http_502_instead_of_a_completion(self):
        def respond(prompt):
            if "bad continuation" not in prompt:
                return _plain_responder("normal answer")(prompt)
            raw_marker = _MARKER_RE.search(prompt)
            assert raw_marker is not None
            malformed = self.WRAPPER + "]<]minimax[>[</B_TOOL_CALLS:" + raw_marker[1]
            malformed += '>\n[{"name":"search_memes","arguments":{"query":"not for display"}}]'
            return [{"kind": "text", "text": part} for part in malformed] + [
                {"kind": "done", "stop_reason": "end_turn"}
            ]

        gateway = Gateway(self._make_backend(respond), api_key="fixture", rpm=60)
        await gateway.start()
        self.addAsyncCleanup(gateway.stop)
        url = f"http://127.0.0.1:{gateway.bound_port}/v1/chat/completions"
        async with aiohttp.ClientSession(headers={"Authorization": "Bearer fixture"}) as session:
            for streaming in (False, True):
                with self.subTest(streaming=streaming):
                    payload = self._payload(messages=[{"role": "user", "content": "bad continuation"}],
                                            tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
                    payload["stream"] = streaming
                    async with session.post(url, json=payload) as response:
                        self.assertEqual(response.status, 502)
                        self.assertEqual(await response.json(), {"error": {
                            "message": "upstream request failed", "type": "upstream_error", "code": None
                        }})
                    payload["messages"] = [{"role": "user", "content": "a new question"}]
                    async with session.post(url, json=payload) as response:
                        self.assertEqual(response.status, 200)
                        self.assertIn("normal answer", await response.text())

    async def test_after_a_reasoning_frame_failed_tool_output_has_no_success_terminator(self):
        def respond(_):
            return [{"kind": "thought", "text": "thinking"}, *_plain_responder(self.ENVELOPE)(None)]

        gateway = Gateway(self._make_backend(respond), api_key="fixture", rpm=60)
        await gateway.start()
        self.addAsyncCleanup(gateway.stop)
        url = f"http://127.0.0.1:{gateway.bound_port}/v1/chat/completions"
        async with aiohttp.ClientSession(headers={"Authorization": "Bearer fixture"}) as session:
            async with session.post(url, json={**self._payload(), "stream": True}) as response:
                self.assertEqual(response.status, 200)
                events = [line[6:] for line in (await response.text()).splitlines() if line.startswith("data: ")]
        self.assertNotIn("[DONE]", events)
        frames = [json.loads(event) for event in events]
        self.assertEqual(frames[-1]["error"]["type"], "upstream_error")
        self.assertEqual(_text_of(frames).strip(), "")
        self.assertFalse(_tool_call_deltas(frames))
        self.assertIsNone(_finish_of(frames))
        self.assertNotIn("]<]minimax", "".join(events))

    async def test_foreign_envelope_cannot_be_combined_with_a_valid_nonce(self):
        prefix = "我看看。"
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")

        def respond(prompt):
            return [
                {"kind": "text", "text": prefix + self.ENVELOPE + "\n"},
                *_split_marker_responder("search_memes", {"query": "cat"})(prompt),
            ]

        chunks = await self._drain(self._make_backend(respond), payload)
        self.assertEqual(_text_of(chunks), prefix)
        self.assertFalse(_tool_call_deltas(chunks))

    def _wrapped_responder(self, wrapper, *, transform=lambda text: text, stop="end_turn"):
        def respond(prompt):
            marker = _MARKER_RE.search(prompt)
            nonce = marker[1] if marker else "0123456789abcdef"
            body = '[{"name":"search_memes","arguments":{"query":"cat"}}]'
            native = "WB_TOOL_CALLS:" + nonce + "\n" + body
            return [
                {"kind": "text", "text": ch} for ch in wrapper + transform(native)
            ] + [{"kind": "done", "stop_reason": stop}]
        return respond

    async def test_observed_wrappers_recover_a_validated_call_without_visible_text(self):
        for wrapper in (self.WRAPPER, self.WRAPPER + self.EXTRA_CLOSE):
            with self.subTest(wrapper=wrapper):
                payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
                chunks = await self._drain(
                    self._make_backend(self._wrapped_responder(wrapper)), payload
                )
                calls = _tool_call_deltas(chunks)
                self.assertEqual(_text_of(chunks), "")
                self.assertEqual(_finish_of(chunks), "tool_calls")
                self.assertEqual(len(calls), 1)
                self.assertEqual(calls[0]["function"]["name"], "search_memes")
                self.assertEqual(json.loads(calls[0]["function"]["arguments"]), {"query": "cat"})
                choice = aggregate_chunks(chunks, payload)["choices"][0]
                self.assertIn(choice["message"].get("content"), (None, ""))
                self.assertEqual(choice["finish_reason"], "tool_calls")
                self.assertEqual(choice["message"]["tool_calls"][0]["function"], calls[0]["function"])

    async def test_observed_wrapper_preserves_named_tool_choice(self):
        tool_choice = {"type": "function", "function": {"name": "search_memes"}}
        named = self._payload(tools=[_SEARCH_MEMES_SCHEMA, _SEND_MEME_SCHEMA], tool_choice=tool_choice)
        chunks = await self._drain(self._make_backend(self._wrapped_responder(self.WRAPPER)), named)
        self.assertEqual([call["function"]["name"] for call in _tool_call_deltas(chunks)], ["search_memes"])
        with self.assertRaises(ChatStreamError):
            await self._drain(self._make_backend(self._wrapped_responder(
                self.WRAPPER, transform=lambda text: text.replace('"search_memes"', '"send_meme"')
            )), named)

    async def test_unrelated_tool_text_cannot_be_skipped_to_reach_a_valid_call(self):
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        for wrapper in (
            self.WRAPPER + ']<]minimax[>[<invoke name="search_memes">{}\n',
            self.WRAPPER + self.EXTRA_CLOSE + self.EXTRA_CLOSE,
        ):
            with self.subTest(wrapper=wrapper):
                await self._assert_no_answer_fails(self._wrapped_responder(wrapper), payload)

    async def test_wrapped_invalid_calls_do_not_leak_or_get_dispatched(self):
        normal = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        for transform, stop in (
            (lambda text: re.sub(r"(?<=WB_TOOL_CALLS:)[0-9a-f]", lambda m: "1" if m[0] == "0" else "0", text, count=1), "end_turn"),
            (lambda text: text.replace('"search_memes"', '"send_meme"'), "end_turn"),
            (lambda text: text + "\nnot part of the call", "end_turn"),
            (lambda text: text.replace('"cat"', '\"]<]minimax[>[<tool_call>\"'), "end_turn"),
            (lambda text: text, "max_tokens"),
        ):
            with self.subTest(stop=stop):
                await self._assert_no_answer_fails(
                    self._wrapped_responder(self.WRAPPER, transform=transform, stop=stop), normal
                )
        disabled = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="none")
        await self._assert_no_answer_fails(self._wrapped_responder(self.WRAPPER), disabled)

    async def test_wrapper_after_a_public_answer_does_not_reopen_tool_channel(self):
        prefix = "这句话是正常回答。\n"
        payload = self._payload(tools=[_SEARCH_MEMES_SCHEMA], tool_choice="auto")
        backend = self._make_backend(self._wrapped_responder(prefix + self.WRAPPER))
        chunks = await self._drain(backend, payload)
        self.assertEqual(_text_of(chunks), prefix)
        self.assertFalse(_tool_call_deltas(chunks))

    async def test_visibly_truncated_marker_is_not_returned_at_end_of_stream(self):
        prefix = "先告诉你一声。"
        chunks = await self._drain(
            self._make_backend(_plain_responder(prefix + "]<]minimax[")), self._payload()
        )
        self.assertEqual(_text_of(chunks), prefix)
        self.assertFalse(_tool_call_deltas(chunks))

    async def test_ordinary_xml_json_and_closing_brackets_are_not_reserved(self):
        text = 'MiniMax 文档示例：<tool_call>示例</tool_call> {"labels":["a"]}'
        chunks = await self._drain(self._make_backend(_plain_responder(text)), self._payload())
        self.assertEqual(_text_of(chunks), text)
        self.assertFalse(_tool_call_deltas(chunks))


class ToolHistoryTests(_Base):
    CALL_ID = "call_ab12cd34"

    def _assistant_call(self):
        return {
            "role": "assistant",
            "content": None,
            "tool_calls": [
                {
                    "id": self.CALL_ID,
                    "type": "function",
                    "function": {
                        "name": "search_memes",
                        "arguments": json.dumps({"query": "cat"}),
                    },
                }
            ],
        }

    async def test_matched_tool_result_continues_with_associated_details(self):
        backend = self._make_backend(_plain_responder("found: cat-001"))
        payload = {
            "model": "glm-5.2",
            "messages": [
                {"role": "user", "content": "find a cat meme"},
                self._assistant_call(),
                {
                    "role": "tool",
                    "tool_call_id": self.CALL_ID,
                    "content": json.dumps({"id": "cat-001"}),
                },
            ],
            "tools": [_SEARCH_MEMES_SCHEMA, _SEND_MEME_SCHEMA],
            "tool_choice": "none",
        }
        chunks = await self._drain(backend, payload)
        self.assertEqual(_text_of(chunks), "found: cat-001")
        self.assertEqual(_finish_of(chunks), "stop")

        prompt = self.fake.prompts[0]
        self.assertIn("cat-001", prompt)
        self.assertIn("search_memes", prompt)
        self.assertIn('"query"', prompt)
        self.assertEqual(prompt.count("find a cat meme"), 1)

    async def test_mismatched_tool_result_is_not_final_valid_turn(self):
        backend = self._make_backend(_plain_responder("ok"))
        payload = {
            "model": "glm-5.2",
            "messages": [
                {"role": "user", "content": "find a cat meme"},
                self._assistant_call(),
                {
                    "role": "tool",
                    "tool_call_id": "call_ffffffff",
                    "content": "orphan",
                },
                {"role": "user", "content": "hi again"},
            ],
            "tools": [_SEARCH_MEMES_SCHEMA],
            "tool_choice": "none",
        }
        try:
            await self._drain(backend, payload)
        except ChatStreamError:
            pass
        prompt = self.fake.prompts[0] if self.fake.prompts else ""
        # Orphan tool result must not be treated as a matched final turn.
        self.assertNotEqual(
            prompt.split("\n")[-1].strip(), "orphan", "orphan leaked as final turn"
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
