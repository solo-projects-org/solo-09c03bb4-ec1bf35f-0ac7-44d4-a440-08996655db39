#!/usr/bin/env python3
"""Streaming-vs-buffered comparison and live verification for the check API.

This script is the benchmark companion to the streaming rewrite of
``POST /api/resampling/check``.  It has three subcommands:

* ``gen-frame`` -- generate the deterministic 50,000-particle frame used by
  the comparison (written to ``bench_data/frame_50k.json``);
* ``verify`` -- run the key behavioural requests against any running server
  (whole/chunked equivalence at arbitrary cuts including UTF-8/number
  boundaries, field reorder, trailing second JSON value -> 422, early 422 for
  a syntax error mid-upload, a small request served while a large chunked
  upload is parked after its top-level ``}``, and drop-and-retransmit);
* ``compare`` (default) -- on this same machine, after warmup, spawn the
  pristine original implementation (materialised from ``git HEAD``) and the
  current streaming implementation with the same interpreter and the same
  vendored runtime dependencies, then for the 50k frame record

    - peak server RSS inside the window from first body byte received to the
      start of ``analyze`` (external ``/proc/<pid>/statm`` sampler plus an
      exact RSS/timestamp marker written by ``scripts/bench_server.py``);
    - latency from the last body chunk sent to the first response byte and to
      the fully read response.

  It writes ``bench_results/metrics.json`` and
  ``bench_results/benchmark_report.md`` and exits non-zero if the new version
  does not show a lower median window peak RSS.

The driver uses only the Python standard library; the spawned servers import
FastAPI/uvicorn/Pydantic from ``indoor-resampling/vendor`` (the same pinned
cp311 wheels the Docker image copies).
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import platform
import random
import socket
import statistics
import struct
import subprocess
import sys
import tarfile
import threading
import time
import urllib.request
from dataclasses import asdict, dataclass
from pathlib import Path
from urllib.parse import urlparse

PROJECT_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = PROJECT_DIR.parent
EXAMPLES_DIR = PROJECT_DIR / "examples"
DATA_DIR = PROJECT_DIR / "bench_data"
RESULTS_DIR = PROJECT_DIR / "bench_results"
WORK_DIR = PROJECT_DIR / ".benchrun"
VENDOR_DIR = PROJECT_DIR / "vendor"
MARKER_DIR = WORK_DIR / "markers"

ENDPOINT = "/api/resampling/check"
FRAME_PARTICLES = 50_000
FRAME_SEED = 20261208
RSS_SAMPLE_INTERVAL_S = 0.0002


# --------------------------------------------------------------------------- #
# Frame generation
# --------------------------------------------------------------------------- #
def generate_frame(n: int = FRAME_PARTICLES, seed: int = FRAME_SEED) -> dict:
    """Deterministic 50k-particle positioning frame.

    Most ids are ASCII; every 1000th id carries CJK/Greek/emoji bytes so the
    upload genuinely spans multi-byte UTF-8 sequences.  Log weights are exact
    decimal strings (the API's precision-preserving path) with a bounded
    range so the Decimal engine work is representative.
    """
    rng = random.Random(seed)
    particle_ids: list[str] = []
    corridors: list[int] = []
    log_weights: list[str] = []
    for i in range(n):
        if i % 1000 == 7:
            particle_ids.append(f"定位粒子-{i:06d}-αβγ😀")
        else:
            particle_ids.append(f"particle-{i:06d}")
        corridors.append(i % 4)
        log_weights.append(f"{rng.uniform(-8.0, 3.0):.12f}")
    prefix = [f"particle-{j:06d}" for j in range(min(8, n))]
    return {
        "particle_ids": particle_ids,
        "corridors": corridors,
        "log_weights": log_weights,
        "target_corridor": 1,
        "n": 64,
        "observed_parent_prefix": prefix,
    }


def frame_to_bytes(frame: dict | None = None) -> bytes:
    return json.dumps(
        frame if frame is not None else generate_frame(),
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def ensure_frame_file(path: Path | str | None = None) -> Path:
    out = Path(path) if path else DATA_DIR / "frame_50k.json"
    if not out.exists():
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_bytes(frame_to_bytes())
    return out


def tricky_frame() -> dict:
    """Small *valid* frame exercising UTF-8 splits, escapes and long numbers.

    All three particle arrays have the same length (4); the deliberately
    awkward scalar encodings are distributed one per particle.
    """
    return {
        "particle_ids": [
            "p0",
            "定位粒子-αβγ-😀",
            "é" * 37,
            'quote\\back"newline\n\t',
        ],
        "corridors": [0, 1, 2, 3],
        "log_weights": [
            "0",                                              # exact string
            "-100000",                                        # extreme decimal
            1111111111111111111111111111111111111111,         # bare big int
            0.1234567890123456789,                            # bare fraction
        ],
        "target_corridor": 1,
        "n": 64,
        "observed_parent_prefix": ["定位粒子-αβγ-😀"],
    }


# --------------------------------------------------------------------------- #
# Minimal stdlib HTTP/1.1 client with precise timing and chunk control
# --------------------------------------------------------------------------- #
@dataclass
class RawResponse:
    status: int
    headers: dict[str, str]
    body: bytes
    t_first_byte_ns: int
    t_end_ns: int
    t_send_start_ns: int = 0
    t_last_sent_ns: int = 0


def _read_chunked_body(initial: bytes, sock: socket.socket) -> bytes:
    body = bytearray(initial)
    out = bytearray()
    while True:
        while b"\r\n" not in body:
            chunk = sock.recv(65536)
            if not chunk:
                return bytes(out)
            body += chunk
        size_line, _, rest = body.partition(b"\r\n")
        try:
            size = int(size_line.split(b";")[0].strip(), 16)
        except ValueError:
            return bytes(out)
        body = bytearray(rest)
        if size == 0:
            return bytes(out)
        while len(body) < size + 2:
            chunk = sock.recv(65536)
            if not chunk:
                break
            body += chunk
        out += body[:size]
        del body[: size + 2]


def read_http_response(sock: socket.socket, timeout: float = 300) -> RawResponse:
    sock.settimeout(timeout)
    buf = b""
    t_first: int | None = None
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(65536)
        if not chunk:
            break
        if t_first is None:
            t_first = time.monotonic_ns()
        buf += chunk
    if b"\r\n\r\n" not in buf:
        raise RuntimeError(f"malformed/truncated HTTP response: {buf[:200]!r}")
    head, _, body = buf.partition(b"\r\n\r\n")
    lines = head.split(b"\r\n")
    status = int(lines[0].split()[1])
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if b":" in line:
            k, v = line.split(b":", 1)
            headers[k.strip().lower().decode()] = v.strip().decode()

    if "content-length" in headers:
        need = int(headers["content-length"])
        while len(body) < need:
            chunk = sock.recv(65536)
            if not chunk:
                break
            if t_first is None:
                t_first = time.monotonic_ns()
            body += chunk
        body = body[:need]
    elif headers.get("transfer-encoding", "").lower() == "chunked":
        body = _read_chunked_body(body, sock)
    return RawResponse(
        status=status,
        headers=headers,
        body=bytes(body),
        t_first_byte_ns=t_first or time.monotonic_ns(),
        t_end_ns=time.monotonic_ns(),
    )


def _piece_sizes(body_len: int, chunk_size: int | None, cuts: list[int] | None) -> list[int]:
    if cuts:
        boundaries = [0] + sorted(c for c in cuts if 0 < c < body_len) + [body_len]
        sizes = [b - a for a, b in zip(boundaries, boundaries[1:]) if b > a]
        return sizes
    if chunk_size and chunk_size > 0:
        return [chunk_size] * (body_len // chunk_size) + (
            [body_len % chunk_size] if body_len % chunk_size else []
        )
    return [body_len]


def post_raw(
    host: str,
    port: int,
    body: bytes,
    *,
    chunk_size: int | None = None,
    cuts: list[int] | None = None,
    timeout: float = 300,
    path: str = ENDPOINT,
    extra_headers: list[str] | None = None,
) -> RawResponse:
    """POST ``body`` over a fresh socket, split per chunk_size/cuts."""
    sock = socket.create_connection((host, port), timeout=15)
    try:
        header_lines = [
            f"POST {path} HTTP/1.1",
            f"Host: {host}:{port}",
            "Content-Type: application/json",
            f"Content-Length: {len(body)}",
            "Connection: close",
        ]
        if extra_headers:
            header_lines.extend(extra_headers)
        sock.sendall(("\r\n".join(header_lines) + "\r\n\r\n").encode("ascii"))

        t_send_start = time.monotonic_ns()
        pos = 0
        t_last_sent = t_send_start
        for size in _piece_sizes(len(body), chunk_size, cuts):
            sock.sendall(memoryview(body)[pos : pos + size])
            pos += size
            t_last_sent = time.monotonic_ns()

        resp = read_http_response(sock, timeout=timeout)
        resp.t_send_start_ns = t_send_start
        resp.t_last_sent_ns = t_last_sent
        return resp
    finally:
        sock.close()


def wait_health(base_url: str, timeout: float = 90.0) -> bool:
    url = base_url.rstrip("/") + "/health"
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as resp:
                if resp.status == 200 and json.loads(resp.read()) == {"status": "ok"}:
                    return True
        except Exception:
            time.sleep(0.15)
    return False


def host_port(base_url: str) -> tuple[str, int]:
    parsed = urlparse(base_url)
    return parsed.hostname or "127.0.0.1", parsed.port or (443 if parsed.scheme == "https" else 80)


# --------------------------------------------------------------------------- #
# RSS sampling
# --------------------------------------------------------------------------- #
class RssSampler(threading.Thread):
    """Tight external sampler of /proc/<pid>/statm resident pages."""

    def __init__(self, pid: int, interval: float = RSS_SAMPLE_INTERVAL_S):
        super().__init__(daemon=True)
        self.pid = pid
        self.interval = interval
        self.samples: list[tuple[int, int]] = []
        self._stop_event = threading.Event()
        self._page_size = os.sysconf("SC_PAGE_SIZE")

    def run(self) -> None:
        statm = f"/proc/{self.pid}/statm"
        while not self._stop_event.is_set():
            try:
                with open(statm, "rb") as fh:
                    resident_pages = int(fh.read().split()[1])
                self.samples.append(
                    (time.monotonic_ns(), resident_pages * self._page_size // 1024)
                )
            except (FileNotFoundError, ProcessLookupError):
                break
            self._stop_event.wait(self.interval)

    def stop(self) -> None:
        self._stop_event.set()
        self.join(timeout=3)


def read_marker(path: Path, line_count: int) -> tuple[dict | None, int]:
    if not path.exists():
        return None, line_count
    lines = path.read_text(encoding="utf-8").splitlines()
    marker = None
    for line in lines[line_count:]:
        try:
            rec = json.loads(line)
        except json.JSONDecodeError:
            continue
        if rec.get("event") == "analyze_start":
            marker = rec
    return marker, len(lines)


def count_lines(path: Path) -> int:
    if not path.exists():
        return 0
    return len(path.read_text(encoding="utf-8").splitlines())


# --------------------------------------------------------------------------- #
# Original snapshot materialisation + server process management
# --------------------------------------------------------------------------- #
def materialize_original(dest: Path) -> Path:
    """Extract the pristine indoor-resampling/ tree from git HEAD."""
    app_dir = dest / "indoor-resampling"
    if (app_dir / "app" / "main.py").is_file():
        return app_dir
    dest.mkdir(parents=True, exist_ok=True)
    proc = subprocess.run(
        ["git", "archive", "HEAD", "indoor-resampling"],
        cwd=str(REPO_ROOT),
        check=True,
        capture_output=True,
    )
    with tarfile.open(fileobj=io.BytesIO(proc.stdout), mode="r:") as tf:
        tf.extractall(dest)  # archive is our own trusted git tree
    if not (app_dir / "app" / "main.py").is_file():
        raise RuntimeError(f"failed to materialize original snapshot under {dest}")
    return app_dir


class BenchServer:
    def __init__(self, name: str, app_dir: Path, port: int, marker: Path,
                 log_path: Path, python_exe: str):
        self.name = name
        self.app_dir = app_dir
        self.port = port
        self.marker = marker
        self.log_path = log_path
        self.python_exe = python_exe
        self.proc: subprocess.Popen | None = None
        self._log_f = None

    def start(self) -> None:
        self.marker.parent.mkdir(parents=True, exist_ok=True)
        self.marker.unlink(missing_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_f = self.log_path.open("wb")
        env = os.environ.copy()
        env["PYTHONPATH"] = str(VENDOR_DIR) + (
            os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
        )
        env["PYTHONUNBUFFERED"] = "1"
        self.proc = subprocess.Popen(
            [
                self.python_exe,
                str(PROJECT_DIR / "scripts" / "bench_server.py"),
                "--app-dir",
                str(self.app_dir),
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--marker-file",
                str(self.marker),
            ],
            cwd=str(self.app_dir),
            env=env,
            stdout=self._log_f,
            stderr=subprocess.STDOUT,
        )

    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        if self._log_f is not None:
            self._log_f.close()

    def log_tail(self, n: int = 4000) -> str:
        try:
            return self.log_path.read_text(errors="replace")[-n:]
        except OSError:
            return ""


# --------------------------------------------------------------------------- #
# Live behavioural verification
# --------------------------------------------------------------------------- #
@dataclass
class CheckResult:
    name: str
    ok: bool
    detail: str = ""
    elapsed_ms: float | None = None


def _json_or_none(body: bytes):
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        return None


def run_verify(base_url: str, frame_path: Path | None, *, verbose: bool = True) -> list[CheckResult]:
    host, port = host_port(base_url)
    results: list[CheckResult] = []

    def record(name: str, ok: bool, detail: str = "", elapsed_ms: float | None = None) -> None:
        results.append(CheckResult(name, ok, detail, elapsed_ms))
        if verbose:
            flag = "PASS" if ok else "FAIL"
            extra = f" ({elapsed_ms:.0f} ms)" if elapsed_ms is not None else ""
            print(f"  [{flag}] {name}{extra}  {detail}")

    print(f"== verify against {base_url} ==")

    # 0. health -----------------------------------------------------------
    t0 = time.monotonic_ns()
    try:
        with urllib.request.urlopen(base_url.rstrip("/") + "/health", timeout=10) as r:
            health = json.loads(r.read())
        record("health", r.status == 200 and health == {"status": "ok"}, str(health),
               (time.monotonic_ns() - t0) / 1e6)
    except Exception as exc:
        record("health", False, repr(exc))
        return results

    # 1. in-repo samples: whole vs many chunkings over real sockets -------
    for example in sorted(EXAMPLES_DIR.glob("*.json")):
        body = example.read_bytes()
        r = post_raw(host, port, body)
        expected = _json_or_none(r.body)
        whole_ok = r.status == 200 and expected is not None
        record(f"sample/{example.name}/whole", whole_ok,
               f"HTTP {r.status}, {len(body)} bytes")
        if not whole_ok:
            record(f"sample/{example.name}/chunks", False, r.body[:200].decode("replace"))
            continue
        for cs in (1, 2, 3, 7, 64, 4096):
            rr = post_raw(host, port, body, chunk_size=cs)
            ok = rr.status == 200 and _json_or_none(rr.body) == expected
            record(f"sample/{example.name}/chunk-size-{cs}", ok,
                   f"HTTP {rr.status}, last-chunk->first-byte "
                   f"{(rr.t_first_byte_ns - rr.t_last_sent_ns) / 1e6:.1f} ms")
        rng = random.Random(0xC0FFEE ^ len(body))
        cuts = sorted({rng.randrange(1, len(body)) for _ in range(min(10, len(body) - 1))})
        rr = post_raw(host, port, body, cuts=cuts)
        ok = rr.status == 200 and _json_or_none(rr.body) == expected
        record(f"sample/{example.name}/random-cuts", ok, f"cuts={cuts[:8]}")

    # 2. adversarial UTF-8 / number splits on a tricky frame --------------
    tricky = frame_to_bytes(tricky_frame())
    rw = post_raw(host, port, tricky)
    tricky_expected = _json_or_none(rw.body)
    record("tricky/whole", rw.status == 200 and tricky_expected is not None,
           f"HTTP {rw.status}")
    if tricky_expected is not None:
        cuts: set[int] = set()
        # cuts inside multibyte UTF-8 sequences: cut after byte 1 and 2
        for i, b in enumerate(tricky):
            if b >= 0xC2 and i + 1 < len(tricky) and tricky[i + 1] & 0xC0 == 0x80:
                if b >= 0xE0:  # 3-byte char
                    cuts.add(i + 1)
                    cuts.add(i + 2)
                    break
                if b >= 0xC2:  # 2-byte char
                    cuts.add(i + 1)
                    break
        digit_run = tricky.find(b"1111111111")
        if digit_run >= 0:
            cuts.update(range(digit_run + 1, digit_run + 12))
        # plus a handful of arbitrary boundaries
        rng = random.Random(7)
        cuts.update(rng.randrange(1, len(tricky)) for _ in range(12))
        rr = post_raw(host, port, tricky, cuts=sorted(cuts))
        record("tricky/splits-inside-utf8-and-number",
               rr.status == 200 and _json_or_none(rr.body) == tricky_expected,
               f"{len(cuts)} cuts, HTTP {rr.status}")

    # 3. field reorder -----------------------------------------------------
    ex1 = json.loads((EXAMPLES_DIR / "1_equal_weight_no_prefix.json").read_text())
    reordered = {k: ex1[k] for k in (
        "n", "observed_parent_prefix", "log_weights", "target_corridor",
        "corridors", "particle_ids",
    )}
    rb = json.dumps(reordered, ensure_ascii=False, separators=(",", ":")).encode()
    r1 = post_raw(host, port, (EXAMPLES_DIR / "1_equal_weight_no_prefix.json").read_bytes())
    rr = post_raw(host, port, rb)
    record("field-order/reordered",
           rr.status == 200 and _json_or_none(rr.body) == _json_or_none(r1.body),
           f"HTTP {rr.status}")

    # 4. trailing second JSON value -> 422; trailing whitespace -> 200 -----
    good1 = (EXAMPLES_DIR / "1_equal_weight_no_prefix.json").read_bytes()
    for suffix, label in ((b'{"n": 2}', "second-object"), (b" 42", "second-number"),
                         (b' "x"', "second-string"), (b" true", "second-literal")):
        rr = post_raw(host, port, good1 + suffix)
        record(f"trailing/{label}-422", rr.status == 422,
               f"HTTP {rr.status}, detail={_json_or_none(rr.body)}")
    rr = post_raw(host, port, good1 + b"  \r\n\t")
    record("trailing/whitespace-only-200", rr.status == 200, f"HTTP {rr.status}")

    # 5. syntax error determinate in the first chunk -> immediate 422 ----
    bad = b"{," + b" " * 4096 + b'"n": 1}'
    sock = socket.create_connection((host, port), timeout=10)
    try:
        sock.settimeout(10)
        sock.sendall(
            f"POST {ENDPOINT} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(bad)}\r\nConnection: close\r\n\r\n".encode()
        )
        t0 = time.monotonic_ns()
        sock.sendall(b"{,")  # the grammar violation is already in these 2 bytes
        er = read_http_response(sock, timeout=10)
        dt = (time.monotonic_ns() - t0) / 1e6
        record("early-syntax/422-while-uploading", er.status == 422,
               f"HTTP {er.status} in {dt:.0f} ms before the rest was sent; "
               f"body={er.body[:120]!r}", elapsed_ms=dt)
    except Exception as exc:
        record("early-syntax/422-while-uploading", False, repr(exc))
    finally:
        sock.close()

    # 6. large frame paused after root '}': small request completes first --
    frame_file = ensure_frame_file(frame_path)
    big_body = frame_file.read_bytes()
    canon_big = post_raw(host, port, big_body, chunk_size=8192, timeout=300)
    canon_big_json = _json_or_none(canon_big.body)
    record("large-50k/chunked-equivalence",
           canon_big.status == 200 and canon_big_json is not None,
           f"{len(big_body)} bytes, HTTP {canon_big.status}")

    big_sock = socket.create_connection((host, port), timeout=300)
    try:
        big_sock.settimeout(300)
        big_sock.sendall(
            f"POST {ENDPOINT} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            "Content-Type: application/json\r\nTransfer-Encoding: chunked\r\n"
            "Connection: close\r\n\r\n".encode()
        )
        big_sock.sendall(f"{len(big_body):x}\r\n".encode() + big_body + b"\r\n")
        time.sleep(0.5)  # let the server parse through the root '}' and park
        small_body = (EXAMPLES_DIR / "2_one_draw_reported_p0.json").read_bytes()
        t_small0 = time.monotonic_ns()
        sr = post_raw(host, port, small_body, chunk_size=1)
        small_dt = (sr.t_end_ns - t_small0) / 1e6
        small_json = _json_or_none(sr.body)
        small_ok = (
            sr.status == 200 and small_json is not None
            and abs(small_json["miss_probability_given_prefix"] - 1.0) < 1e-9
        )
        record("concurrency/small-frame-during-big-pause", small_ok,
               f"small sample-2 HTTP {sr.status} in {small_dt:.0f} ms "
               f"(conditional miss={None if small_json is None else small_json['miss_probability_given_prefix']})",
               elapsed_ms=small_dt)
        # Terminate the chunked body; the big check may now run.
        big_sock.sendall(b"0\r\n\r\n")
        br = read_http_response(big_sock, timeout=300)
        big_json = _json_or_none(br.body)
        big_ok = br.status == 200 and big_json == canon_big_json
        record("concurrency/big-frame-after-terminator", big_ok,
               f"big HTTP {br.status}, last-chunk->response "
               f"{(br.t_end_ns - (br.t_last_sent_ns or br.t_first_byte_ns)) / 1e6:.0f} ms")
    except Exception as exc:
        record("concurrency/pause-scenario", False, repr(exc))
    finally:
        big_sock.close()

    # 7. abort mid-upload then retransmit the whole frame ------------------
    retry_body = (EXAMPLES_DIR / "1_equal_weight_no_prefix.json").read_bytes()
    expected_retry = _json_or_none(post_raw(host, port, retry_body).body)
    for attempt in (1, 2):
        sock = socket.create_connection((host, port), timeout=10)
        try:
            sock.sendall(
                f"POST {ENDPOINT} HTTP/1.1\r\nHost: {host}:{port}\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(retry_body)}\r\nConnection: close\r\n\r\n".encode()
            )
            sock.sendall(retry_body[: len(retry_body) // 2])
            # Abortive close (linger 0) to simulate a dropped line.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            sock.close()
        except Exception:
            sock.close()
        time.sleep(0.4)
        rr = post_raw(host, port, retry_body)
        ok = rr.status == 200 and _json_or_none(rr.body) == expected_retry
        record(f"reconnect/retransmit-attempt-{attempt}", ok, f"HTTP {rr.status}")

    passed = sum(1 for r in results if r.ok)
    print(f"== verify summary: {passed}/{len(results)} checks passed ==")
    return results


# --------------------------------------------------------------------------- #
# compare command
# --------------------------------------------------------------------------- #
def _aggregate(runs: list[dict], key: str) -> dict[str, float]:
    values = [r[key] for r in runs]
    return {
        "median": round(statistics.median(values), 2),
        "mean": round(statistics.mean(values), 2),
        "min": round(min(values), 2),
        "max": round(max(values), 2),
    }


def cmd_gen_frame(args: argparse.Namespace) -> int:
    path = ensure_frame_file(args.out)
    data = path.read_bytes()
    print(f"wrote {path}")
    print(f"particles={FRAME_PARTICLES} bytes={len(data)} sha256={hashlib.sha256(data).hexdigest()[:16]}")
    return 0


def cmd_verify(args: argparse.Namespace) -> int:
    frame_path = Path(args.frame) if args.frame else None
    results = run_verify(args.url, frame_path)
    return 0 if all(r.ok for r in results) else 1


def cmd_compare(args: argparse.Namespace) -> int:
    frame_path = ensure_frame_file(args.frame)
    body = frame_path.read_bytes()
    frame_sha = hashlib.sha256(body).hexdigest()

    python_exe = args.python or (
        "/usr/bin/python3" if Path("/usr/bin/python3").exists() else sys.executable
    )
    orig_app_dir = materialize_original(WORK_DIR / "original-src")
    MARKER_DIR.mkdir(parents=True, exist_ok=True)
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)

    servers: dict[str, BenchServer] = {}
    try:
        for name, app_dir, port in (
            ("original", orig_app_dir, args.port_orig),
            ("new", PROJECT_DIR, args.port_new),
        ):
            srv = BenchServer(
                name=name,
                app_dir=app_dir,
                port=port,
                marker=MARKER_DIR / f"{name}.log",
                log_path=WORK_DIR / f"server-{name}.log",
                python_exe=python_exe,
            )
            srv.start()
            if not wait_health(srv.base_url(), timeout=120):
                print(f"ERROR: {name} server did not become healthy; log tail:")
                print(srv.log_tail())
                return 2
            servers[name] = srv
            print(f"started {name}: {srv.base_url()}  (app={app_dir})")

        # ---- warmup: identical small samples + one 50k frame per variant -
        print("== warmup ==")
        canonical: dict[str, dict] = {}
        for name, srv in servers.items():
            host, port = host_port(srv.base_url())
            for example in sorted(EXAMPLES_DIR.glob("*.json")):
                eb = example.read_bytes()
                r = post_raw(host, port, eb)
                if r.status != 200:
                    print(f"warmup sample {example.name} against {name}: HTTP {r.status} {r.body[:200]!r}")
                    return 2
            wr = post_raw(host, port, body, chunk_size=16384, timeout=600)
            if wr.status != 200:
                print(f"warmup 50k against {name}: HTTP {wr.status} {wr.body[:500]!r}")
                print(srv.log_tail())
                return 2
            canonical[name] = _json_or_none(wr.body)
            print(f"  warmup {name}: 6 samples + 50k frame OK "
                  f"(last-chunk->response {(wr.t_end_ns - wr.t_last_sent_ns)/1e6:.0f} ms)")
        if canonical["original"] != canonical["new"]:
            print("ERROR: original and new 50k warmup responses differ")
            return 2
        print("  original/new 50k responses are identical")

        # ---- measured runs ------------------------------------------------
        print(f"== measured runs: {args.runs} rounds x 2 variants, "
              f"chunk={args.chunk_size} B ==")
        metrics: dict[str, list[dict]] = {"original": [], "new": []}
        for run_idx in range(args.runs):
            for name in ("original", "new"):
                srv = servers[name]
                host, port = host_port(srv.base_url())
                marker = MARKER_DIR / f"{name}.log"
                lines_before = count_lines(marker)
                sampler = RssSampler(srv.proc.pid)  # type: ignore[union-attr]
                sampler.start()
                try:
                    r = post_raw(host, port, body, chunk_size=args.chunk_size, timeout=600)
                finally:
                    sampler.stop()
                marker_rec, _ = read_marker(marker, lines_before)

                if r.status != 200 or _json_or_none(r.body) != canonical[name]:
                    print(f"ERROR: measured {name} run {run_idx} failed: "
                          f"HTTP {r.status} {r.body[:300]!r}")
                    print(srv.log_tail())
                    return 2

                t_lo = r.t_send_start_ns - 20_000_000
                t_hi = (marker_rec or {}).get("t_ns", r.t_last_sent_ns) + 2_000_000
                window_rss = [rss for t_ns, rss in sampler.samples if t_lo <= t_ns <= t_hi]
                peak_rss = max(window_rss) if window_rss else max((rss for _, rss in sampler.samples), default=0)
                rec = {
                    "run": run_idx,
                    "variant": name,
                    "status": r.status,
                    "peak_rss_window_kb": peak_rss,
                    "rss_at_analyze_start_kb": (marker_rec or {}).get("rss_kb"),
                    "samples_in_window": len(window_rss),
                    "last_chunk_to_first_byte_ms": round(
                        (r.t_first_byte_ns - r.t_last_sent_ns) / 1e6, 3),
                    "last_chunk_to_response_end_ms": round(
                        (r.t_end_ns - r.t_last_sent_ns) / 1e6, 3),
                    "send_duration_ms": round(
                        (r.t_last_sent_ns - r.t_send_start_ns) / 1e6, 3),
                    "request_total_ms": round(
                        (r.t_end_ns - r.t_send_start_ns) / 1e6, 3),
                }
                metrics[name].append(rec)
                print(f"  run {run_idx} {name:8s}: peakRSS(window)={peak_rss:7d} KB "
                      f"RSS@analyze={rec['rss_at_analyze_start_kb']:7d} KB "
                      f"lastChunk->firstByte={rec['last_chunk_to_first_byte_ms']:9.1f} ms "
                      f"->end={rec['last_chunk_to_response_end_ms']:9.1f} ms")

        agg = {
            name: {
                "peak_rss_window_kb": _aggregate(runs, "peak_rss_window_kb"),
                "rss_at_analyze_start_kb": _aggregate(
                    [r for r in runs if r["rss_at_analyze_start_kb"]],
                    "rss_at_analyze_start_kb"),
                "last_chunk_to_first_byte_ms": _aggregate(runs, "last_chunk_to_first_byte_ms"),
                "last_chunk_to_response_end_ms": _aggregate(runs, "last_chunk_to_response_end_ms"),
            }
            for name, runs in metrics.items()
        }
        rss_median_new = agg["new"]["peak_rss_window_kb"]["median"]
        rss_median_orig = agg["original"]["peak_rss_window_kb"]["median"]
        rss_pass = rss_median_new < rss_median_orig
        print(f"== RSS verdict: original median {rss_median_orig:.0f} KB vs "
              f"new median {rss_median_new:.0f} KB -> "
              f"{'NEW LOWER (PASS)' if rss_pass else 'NEW NOT LOWER (FAIL)'} ==")

        # ---- live behavioural checklist against the new server -------------
        verify_results: list[CheckResult] = []
        if not args.no_verify:
            print("== behavioural verification against the new server ==")
            verify_results = run_verify(servers["new"].base_url(), frame_path)

        # ---- write artefacts ----------------------------------------------
        env_info = {
            "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python_driver": sys.version.split()[0],
            "python_server": python_exe,
            "cpu_count": os.cpu_count(),
            "mem_total_gb": round(os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") / 1024**3, 2),
            "frame_file": str(frame_path.relative_to(PROJECT_DIR)) if frame_path.is_relative_to(PROJECT_DIR) else str(frame_path),
            "frame_particles": FRAME_PARTICLES,
            "frame_bytes": len(body),
            "frame_sha256": frame_sha,
            "chunk_size_bytes": args.chunk_size,
            "runs": args.runs,
            "dependency_pins": [
                line.strip()
                for line in (PROJECT_DIR / "requirements.txt").read_text().splitlines()
                if line.strip() and not line.lstrip().startswith("#")
            ],
        }
        report_data = {
            "environment": env_info,
            "metrics": metrics,
            "aggregate": agg,
            "rss_pass": rss_pass,
            "verify": [asdict(r) for r in verify_results],
            "verify_passed": all(r.ok for r in verify_results) if verify_results else None,
        }
        (RESULTS_DIR / "metrics.json").write_text(
            json.dumps(report_data, ensure_ascii=False, indent=2), encoding="utf-8")
        report_md = _render_report(report_data)
        (RESULTS_DIR / "benchmark_report.md").write_text(report_md, encoding="utf-8")
        print(f"wrote {RESULTS_DIR / 'metrics.json'}")
        print(f"wrote {RESULTS_DIR / 'benchmark_report.md'}")

        overall_ok = rss_pass and (not verify_results or all(r.ok for r in verify_results))
        return 0 if overall_ok else 1
    finally:
        if args.keep_servers:
            print("servers left running (--keep-servers):")
            for name, srv in servers.items():
                print(f"  {name}: {srv.base_url()}  log={srv.log_path}")
        else:
            for srv in servers.values():
                srv.stop()


def _render_report(data: dict) -> str:
    env = data["environment"]
    agg = data["aggregate"]
    lines: list[str] = []
    lines.append("# 原版 vs 流式新版：接收/解码峰值 RSS 与末块延迟实测报告\n")
    lines.append(f"- 生成时间：{env['generated_at']}")
    lines.append(f"- 机器：{env['platform']} ({env['machine']})，{env['cpu_count']} CPU，"
                 f"内存 {env['mem_total_gb']} GiB")
    lines.append(f"- 驱动 Python：{env['python_driver']}；服务解释器：`{env['python_server']}`")
    lines.append(f"- 依赖：{', '.join(env['dependency_pins'])}（`vendor/` 内 cp311 manylinux wheel，"
                 f"与 Dockerfile 的 python:3.11-slim-bookworm 运行时一致）")
    lines.append(f"- 帧：`{env['frame_file']}`，{env['frame_particles']} 粒子，"
                 f"{env['frame_bytes']} 字节，sha256 `{env['frame_sha256'][:24]}…`")
    lines.append(f"- 测量：每轮客户端按 {env['chunk_size_bytes']} 字节分块发送；"
                 f"每个变体 {env['runs']} 次；预热 = 6 个仓内小样 + 1 次 5 万帧")
    lines.append("- RSS 窗口：驱动进程以 ~200 µs 间隔采样 `/proc/<server_pid>/statm`，"
                 "窗口起点为首个 body 块发送前，终点为服务端 `bench_server.py` 包裹的 "
                 "`analyze` 入口标记（`CLOCK_MONOTONIC` 跨进程同时钟）；"
                 "`RSS@analyze` 为标记时刻 `/proc/self/status VmRSS`。\n")

    lines.append("## 汇总（中位数 / 最小 / 最大）\n")
    lines.append("| 变体 | 窗口峰值 RSS 中位 (KB) | 窗口峰值 min/max (KB) | RSS@analyze 中位 (KB) | 末块→首字节 中位 (ms) | 末块→响应完成 中位 (ms) |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for name, label in (("original", "原版（git HEAD 整帧缓冲）"), ("new", "新版（流式增量解码）")):
        a = agg[name]
        p = a["peak_rss_window_kb"]
        m = a["rss_at_analyze_start_kb"]
        f = a["last_chunk_to_first_byte_ms"]
        e = a["last_chunk_to_response_end_ms"]
        lines.append(
            f"| {label} | **{p['median']:.0f}** | {p['min']:.0f} / {p['max']:.0f} | "
            f"{m['median']:.0f} | {f['median']:.1f} | {e['median']:.1f} |"
        )
    verdict = "通过：新版窗口峰值 RSS 中位数低于原版。" if data["rss_pass"] else "未通过：新版 RSS 未低于原版。"
    lines.append(f"\n**RSS 判定：{verdict}**\n")

    lines.append("## 逐次测量\n")
    lines.append("| 变体 | run | 窗口峰值 RSS (KB) | RSS@analyze (KB) | 窗口样本数 | 末块→首字节 (ms) | 末块→响应完成 (ms) | 发送耗时 (ms) |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for name in ("original", "new"):
        for r in data["metrics"][name]:
            lines.append(
                f"| {name} | {r['run']} | {r['peak_rss_window_kb']} | "
                f"{r['rss_at_analyze_start_kb']} | {r['samples_in_window']} | "
                f"{r['last_chunk_to_first_byte_ms']:.1f} | "
                f"{r['last_chunk_to_response_end_ms']:.1f} | {r['send_duration_ms']:.1f} |"
            )

    if data.get("verify"):
        passed = sum(1 for c in data["verify"] if c["ok"])
        lines.append(f"\n## 关键请求核对（新版服务，{passed}/{len(data['verify'])} 通过）\n")
        lines.append("| 检查 | 结果 | 明细 |")
        lines.append("|---|---|---|")
        for c in data["verify"]:
            detail = c["detail"].replace("|", "\\|")
            lines.append(f"| {c['name']} | {'PASS' if c['ok'] else 'FAIL'} | {detail} |")

    lines.append("\n## 复现\n")
    lines.append("```bash")
    lines.append("cd indoor-resampling")
    lines.append("python3 scripts/bench_compare.py gen-frame")
    lines.append("python3 scripts/bench_compare.py compare --runs 5")
    lines.append("# 或对 Docker Compose 启动的服务只跑行为核对：")
    lines.append("docker compose up --build -d")
    lines.append("python3 scripts/bench_compare.py verify --url http://127.0.0.1:8000")
    lines.append("```\n")
    lines.append("> 注：本沙箱无 Docker 守护进程且无 root/用户命名空间权限，"
                 "RSS 对比由同一 Python 3.11 与 `vendor/` 中与镜像相同的 cp311 wheel "
                 "直接启动两个变体完成；Docker Compose 构建路径见 README。")
    return "\n".join(lines) + "\n"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command")

    p_gen = sub.add_parser("gen-frame", help="generate bench_data/frame_50k.json")
    p_gen.add_argument("--out", default=None)
    p_gen.set_defaults(func=cmd_gen_frame)

    p_ver = sub.add_parser("verify", help="run behavioural checks against a running server")
    p_ver.add_argument("--url", default="http://127.0.0.1:8000")
    p_ver.add_argument("--frame", default=None)
    p_ver.set_defaults(func=cmd_verify)

    p_cmp = sub.add_parser("compare", help="spawn original+new and benchmark RSS/latency")
    p_cmp.add_argument("--runs", type=int, default=5)
    p_cmp.add_argument("--chunk-size", type=int, default=16384)
    p_cmp.add_argument("--frame", default=None)
    p_cmp.add_argument("--port-orig", type=int, default=8131)
    p_cmp.add_argument("--port-new", type=int, default=8132)
    p_cmp.add_argument("--python", default=None, help="interpreter for spawned servers")
    p_cmp.add_argument("--no-verify", action="store_true", help="skip live checklist")
    p_cmp.add_argument("--keep-servers", action="store_true")
    p_cmp.set_defaults(func=cmd_compare)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        args = parser.parse_args(["compare"])
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
