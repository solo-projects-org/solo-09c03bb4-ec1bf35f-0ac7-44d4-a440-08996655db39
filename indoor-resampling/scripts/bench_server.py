#!/usr/bin/env python3
"""Benchmark server runner: start one app variant with an analyze-start marker.

``scripts/bench_compare.py`` spawns this runner once per variant (the pristine
git-HEAD original materialized into ``.benchrun/`` and the current streaming
tree) with the same interpreter and the same vendored dependencies.

The runner wraps ``app.main.analyze`` so that the exact instant the check
computation begins is recorded, together with the process RSS at that moment,
into a JSON-lines marker file.  The benchmark driver runs an external RSS
sampler over ``/proc/<pid>/statm`` and brackets the receive->check window
with the driver's send clock and this marker's ``CLOCK_MONOTONIC`` timestamp
(identical clock domain across processes on one host).

Usage:
    python scripts/bench_server.py --app-dir /path/to/project \
        --port 8123 --marker-file /path/to/markers/new.log
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path


def read_rss_kb() -> int:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except OSError:
        pass
    page_size = os.sysconf("SC_PAGE_SIZE")
    with open("/proc/self/statm", "rb") as fh:
        resident_pages = int(fh.read().split()[1])
    return resident_pages * page_size // 1024


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app-dir", required=True,
                        help="Directory containing the app/ package to serve.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--marker-file", default=None,
                        help="JSON-lines file for analyze-start markers.")
    args = parser.parse_args()

    app_dir = Path(args.app_dir).resolve()
    sys.path.insert(0, str(app_dir))

    import uvicorn  # noqa: E402
    import app.main as main_mod  # noqa: E402

    marker_path = Path(args.marker_file) if args.marker_file else None
    if marker_path is not None:
        marker_path.parent.mkdir(parents=True, exist_ok=True)

    original_analyze = main_mod.analyze

    def marked_analyze(*args, **kwargs):
        if marker_path is not None:
            try:
                record = {
                    "event": "analyze_start",
                    "t_ns": time.monotonic_ns(),
                    "rss_kb": read_rss_kb(),
                    "pid": os.getpid(),
                    "app_dir": str(app_dir),
                }
                with marker_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(record, ensure_ascii=False) + "\n")
                    fh.flush()
                    os.fsync(fh.fileno())
            except Exception:  # pragma: no cover - instrumentation must not break
                pass
        return original_analyze(*args, **kwargs)

    # The endpoint resolves ``analyze`` as a module global, so replacing it
    # here instruments both the original and the streaming app identically.
    main_mod.analyze = marked_analyze

    uvicorn.run(
        main_mod.app,
        host=args.host,
        port=args.port,
        log_level="warning",
        access_log=False,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
