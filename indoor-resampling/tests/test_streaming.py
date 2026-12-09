"""Tests for the incremental streaming request decoder.

Covers the guarantees called out for the large-frame path:

* every chunking of every in-repo sample -- including splits in the middle of
  UTF-8 sequences and JSON numbers -- decodes to exactly the same fields as a
  single ``json.loads`` of the whole body;
* the HTTP/ASGI endpoint returns the same response for chunked and whole
  bodies (via a scripted ASGI receive channel, no real socket needed);
* a root object whose closing brace has arrived but whose body stream is not
  finished keeps the request open and does not run the check until end-of-body;
* a small concurrent request is served while a large upload is paused after
  its top-level closing brace;
* trailing second JSON values and definite syntax errors yield 422.
"""

from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.main import app
from app.streaming import CheckFrameParser, FrameParseError

ROOT = Path(__file__).resolve().parent.parent
EXAMPLES = sorted((ROOT / "examples").glob("*.json"))

client = TestClient(app)


# --------------------------------------------------------------------------- #
# Parser-level: chunk boundaries must be observationally equivalent to a
# single-shot decode.
# --------------------------------------------------------------------------- #
def parse_with_cuts(data: bytes, cuts) -> dict:
    parser = CheckFrameParser()
    start = 0
    for cut in cuts:
        parser.feed(data[start:cut])
        start = cut
    parser.feed(data[start:])
    return parser.finish()


@pytest.mark.parametrize("example", EXAMPLES, ids=lambda p: p.name)
def test_every_two_chunk_boundary_matches_json(example):
    data = example.read_bytes()
    expected = json.loads(data.decode("utf-8"))
    for cut in range(1, len(data)):
        got = parse_with_cuts(data, [cut])
        assert got == expected, f"split at byte {cut} changed the frame"


@pytest.mark.parametrize("example", EXAMPLES, ids=lambda p: p.name)
def test_byte_at_a_time_matches_json(example):
    data = example.read_bytes()
    expected = json.loads(data.decode("utf-8"))
    got = parse_with_cuts(data, list(range(1, len(data))))
    assert got == expected


def _tricky_frame() -> dict:
    return {
        "particle_ids": [
            "p0",
            "定位粒子-αβγ-😀",          # 3-byte and 4-byte UTF-8
            "é" * 37,                    # repeated 2-byte sequence
            'quote\\back"newline\n\t',  # every common escape
        ],
        "corridors": [0, 1, 2, 3],
        "log_weights": [
            "0",
            "-100000",
            "1e999",                     # string, exact Decimal path
            123456789012345678901234567890,  # bare big int
            0.1234567890123456789,       # bare fraction -> float repr
            1e-10,
            -2.5e3,
            -0,
        ],
        "target_corridor": 1,
        "n": 64,
        "observed_parent_prefix": ["定位粒子-αβγ-😀", 'quote\\back"newline\n\t'],
    }


def test_tricky_frame_all_splits_and_random_chunkings():
    obj = _tricky_frame()
    data = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
    expected = json.loads(data.decode("utf-8"))

    for cut in range(1, len(data)):
        assert parse_with_cuts(data, [cut]) == expected

    rng = random.Random(20261209)
    for _ in range(300):
        k = rng.randint(1, 25)
        cuts = sorted({rng.randrange(1, len(data)) for _ in range(k)})
        assert parse_with_cuts(data, cuts) == expected


def test_splits_inside_utf8_and_numbers_explicitly():
    # Construct a body where chosen cuts land inside a multibyte char and in
    # the middle of a long number token.
    body = json.dumps(
        {
            "particle_ids": ["中" * 4],
            "corridors": [0],
            "log_weights": [1111111111111111111111111111111111111111],
            "target_corridor": 0,
            "n": 1,
            "observed_parent_prefix": [],
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    # Locate the UTF-8 run of 中 (E4 B8 AD x4) and the long digit run.
    utf8_cut = body.index("中".encode()) + 1  # after first byte of first char?
    # cut exactly after the first byte of the first 3-byte character
    first_zhong = body.index("中".encode())
    for cut in (first_zhong + 1, first_zhong + 2, first_zhong + 3):
        got = parse_with_cuts(body, [cut])
        assert got["particle_ids"] == ["中" * 4]

    digit_start = body.index(b"111111")
    for cut in range(digit_start + 1, digit_start + 40):
        got = parse_with_cuts(body, [cut])
        assert got["log_weights"] == [1111111111111111111111111111111111111111]


def test_bom_accepted_and_split_across_chunks():
    body = (
        b"\xef\xbb\xbf"
        b'{"particle_ids":["a"],"corridors":[0],"log_weights":["0"],'
        b'"target_corridor":0,"n":1,"observed_parent_prefix":[]}'
    )
    expected = {
        "particle_ids": ["a"], "corridors": [0], "log_weights": ["0"],
        "target_corridor": 0, "n": 1, "observed_parent_prefix": [],
    }
    # BOM bytes split individually and at every boundary.
    for cuts in ([1], [2], [1, 2], [1, 2, 3], list(range(1, 4))):
        assert parse_with_cuts(body, cuts) == expected
    assert parse_with_cuts(body, [3]) == expected


def test_unicode_escapes_and_surrogate_pairs_survive_splits():
    # 😀 is 😀; split cuts land inside the \uXXXX sequences.
    body = (
        b'{"particle_ids":["a\\uD83D\\uDE00b","\\u00e9"],'
        b'"corridors":[0,1],"log_weights":["0","1"],'
        b'"target_corridor":1,"n":2,"observed_parent_prefix":[]}'
    )
    expected = json.loads(body.decode("utf-8"))
    for cut in range(1, len(body)):
        assert parse_with_cuts(body, [cut]) == expected
    assert parse_with_cuts(body, list(range(1, len(body)))) == expected


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b"{",
        b"[1,2]",
        b'{"n": 1,}',
        b'{"particle_ids": ["a",]',
        b'{"n": 01}',
        b'{"n": 1.}',
        b'{"n": -}',
        b'{"n": 1e}',
        b'{"n": true',
        b'{"unknown": 1}',
        b'{"n": 1} extra',
        b'{"n": 1}{"n": 2}',
        b'{"n": 1} 123',
        b'{"n":\xc3\xa9 1}',
    ],
)
def test_malformed_frames_raise(raw):
    parser = CheckFrameParser()
    with pytest.raises(FrameParseError):
        for byte in raw:  # byte-at-a-time: earliest possible detection
            parser.feed(bytes([byte]))
        parser.finish()


def test_trailing_whitespace_is_accepted():
    body = (
        b'{"particle_ids":["a"],"corridors":[0],"log_weights":["0"],'
        b'"target_corridor":0,"n":1,"observed_parent_prefix":[]}  \r\n\t'
    )
    p = CheckFrameParser()
    p.feed(body)
    data = p.finish()
    assert data["n"] == 1
    assert parse_with_cuts(body, [len(body) - 3])["n"] == 1


# --------------------------------------------------------------------------- #
# Endpoint-level tests with a scripted chunked ASGI receive channel.
# --------------------------------------------------------------------------- #
async def _asgi_post(body: bytes, chunks: list[bytes] | None = None):
    """Call the FastAPI app directly with scripted http.request events.

    The body is delivered in ``chunks`` (default: one event); every event but
    the last carries ``more_body=True``.
    """
    if chunks is None:
        chunks = [body]
    events: list[dict] = [
        {"type": "http.request", "body": chunk, "more_body": idx < len(chunks) - 1}
        for idx, chunk in enumerate(chunks)
    ]
    state = {"status": 0, "headers": [], "body": b""}

    async def receive():
        if events:
            return events.pop(0)
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            state["status"] = message["status"]
            state["headers"] = list(message.get("headers", []))
        elif message["type"] == "http.response.body":
            state["body"] += message.get("body", b"")

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/api/resampling/check",
        "raw_path": b"/api/resampling/check",
        "query_string": b"",
        "headers": [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode()),
        ],
        "client": ("127.0.0.1", 41234),
        "server": ("testserver", 80),
        "root_path": "",
    }
    await app(scope, receive, send)
    return state


def _example_body(name: str) -> bytes:
    return (ROOT / "examples" / name).read_bytes()


def test_endpoint_chunked_matches_whole_for_each_example():
    for path in EXAMPLES:
        body = path.read_bytes()
        whole = client.post(
            "/api/resampling/check",
            content=body,
            headers={"content-type": "application/json"},
        )
        assert whole.status_code == 200, (path.name, whole.text)
        expected = whole.json()

        # A handful of adversarial cut patterns through the real endpoint.
        cut_patterns = [
            [len(body) // 2],
            [1, 2, 3, 7, len(body) // 3, len(body) - 5],
            list(range(1, min(len(body), 40))),  # byte-at-a-time prefix
        ]
        for cuts in cut_patterns:
            chunks = []
            start = 0
            for cut in cuts:
                if cut <= start:
                    continue
                chunks.append(body[start:cut])
                start = cut
            chunks.append(body[start:])
            state = asyncio.run(_asgi_post(body, chunks))
            assert state["status"] == 200, (path.name, state["body"][:300])
            assert json.loads(state["body"]) == expected, path.name


def test_field_reorder_is_accepted_and_equivalent():
    body = json.loads(_example_body("1_equal_weight_no_prefix.json"))
    reordered = {
        "n": body["n"],
        "observed_parent_prefix": body["observed_parent_prefix"],
        "log_weights": body["log_weights"],
        "target_corridor": body["target_corridor"],
        "corridors": body["corridors"],
        "particle_ids": body["particle_ids"],
    }
    resp = client.post("/api/resampling/check", json=reordered)
    assert resp.status_code == 200
    original = client.post(
        "/api/resampling/check", json=body
    ).json()
    assert resp.json() == original


def test_endpoint_trailing_second_value_is_422():
    good = _example_body("1_equal_weight_no_prefix.json")
    for suffix in (b'{"n":2}', b" 123", b' "x"'):
        resp = client.post(
            "/api/resampling/check",
            content=good + suffix,
            headers={"content-type": "application/json"},
        )
        assert resp.status_code == 422, suffix
        assert "detail" in resp.json()


def test_endpoint_syntax_error_is_422():
    resp = client.post(
        "/api/resampling/check",
        content=b'{"particle_ids": [1,,], "n":',
        headers={"content-type": "application/json"},
    )
    assert resp.status_code == 422


def test_endpoint_unknown_field_is_422():
    resp = client.post(
        "/api/resampling/check",
        content=json.dumps({"n": 1, "extra": True}).encode(),
        headers={"content-type": "application/json"},
    )
    assert resp.status_code == 422


def test_root_closed_but_body_open_waits_and_then_answers():
    """Complete document in a more_body=True event, final empty event later."""
    body = _example_body("1_equal_weight_no_prefix.json")

    async def scenario():
        final_gate = asyncio.Event()
        state = {"status": 0, "body": b""}
        data_events = [
            {"type": "http.request", "body": body, "more_body": True},
        ]

        async def receive():
            if data_events:
                return data_events.pop(0)
            await final_gate.wait()
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            if message["type"] == "http.response.start":
                state["status"] = message["status"]
            elif message["type"] == "http.response.body":
                state["body"] += message.get("body", b"")

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/api/resampling/check",
            "raw_path": b"/api/resampling/check",
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "client": ("127.0.0.1", 1),
            "server": ("t", 80),
            "root_path": "",
        }
        task = asyncio.create_task(app(scope, receive, send))
        await asyncio.sleep(0.1)
        assert not task.done()  # parked waiting for end-of-body
        final_gate.set()
        await asyncio.wait_for(task, timeout=10)
        return state

    state = asyncio.run(scenario())
    assert state["status"] == 200
    assert json.loads(state["body"])["replayable"] is True


def test_small_request_served_while_large_upload_paused_after_root_brace():
    """The headline concurrency requirement at the ASGI event-loop level.

    The big frame is delivered complete (its final byte is the root ``}``)
    with ``more_body=True``; the end-of-body event is gated.  While the big
    handler is awaiting that event, a small request must run to completion on
    the same event loop.
    """
    big_obj = {
        "particle_ids": [f"big-{i:06d}" for i in range(2000)],
        "corridors": [i % 4 for i in range(2000)],
        "log_weights": ["0"] * 2000,
        "target_corridor": 1,
        "n": 16,
        "observed_parent_prefix": ["big-000000"],
    }
    big_body = json.dumps(big_obj, separators=(",", ":")).encode()
    small_body = _example_body("2_one_draw_reported_p0.json")

    async def scenario():
        gate = asyncio.Event()
        big_state = {"status": 0, "body": b""}
        big_events = [
            {"type": "http.request", "body": big_body, "more_body": True}
        ]

        async def big_receive():
            if big_events:
                return big_events.pop(0)
            await gate.wait()
            return {"type": "http.request", "body": b"", "more_body": False}

        async def big_send(message):
            if message["type"] == "http.response.start":
                big_state["status"] = message["status"]
            elif message["type"] == "http.response.body":
                big_state["body"] += message.get("body", b"")

        big_scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/api/resampling/check",
            "raw_path": b"/api/resampling/check",
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "client": ("127.0.0.1", 1),
            "server": ("t", 80),
            "root_path": "",
        }
        big_task = asyncio.create_task(
            app(big_scope, big_receive, big_send)
        )
        # Let the big request parse its complete document and park waiting
        # for the end-of-body event.
        await asyncio.sleep(0.2)
        assert not big_task.done(), "big request should still be open"

        small = await _asgi_post(small_body)
        assert small["status"] == 200, small["body"][:300]
        small_json = json.loads(small["body"])
        assert small_json["replayable"] is True
        assert small_json["miss_probability_given_prefix"] == pytest.approx(1.0)

        gate.set()
        await asyncio.wait_for(big_task, timeout=10)
        assert big_state["status"] == 200, big_state["body"][:300]
        big_json = json.loads(big_state["body"])
        assert big_json["replayable"] is True
        return big_json

    big_json = asyncio.run(scenario())
    assert big_json["prefix_length"] == 1


def test_openapi_still_advertises_check_request_body():
    schema = app.openapi()
    op = schema["paths"]["/api/resampling/check"]["post"]
    assert op["requestBody"]["content"]["application/json"]["schema"]
    assert op["responses"]["200"]["content"]["application/json"]["schema"]
