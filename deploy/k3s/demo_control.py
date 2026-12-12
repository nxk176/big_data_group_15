#!/usr/bin/env python3
"""Buttons for the live demo: runs whitelisted deploy/k3s/demo.sh steps and streams their output.

    deploy/k3s/demo.sh panel        (starts this on 127.0.0.1:8051 and opens the /cluster page)

The /cluster page shows the buttons only when this answers. It listens on the main machine's loopback
only, runs nothing but the fixed steps below (one at a time), and accepts a request only from the
dashboard page itself (Origin http://localhost:8050 or http://127.0.0.1:8050).
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEMO = HERE / "demo.sh"
PORT = int(os.environ.get("HARBORTRACE_CONTROL_PORT", "8051"))
ORIGINS = {"http://localhost:8050", "http://127.0.0.1:8050"}
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def workers() -> list[str]:
    out = subprocess.run(
        ["kubectl", "get", "nodes", "-l", "harbortrace.io/role=worker", "-o", "jsonpath={.items[*].metadata.name}"],
        capture_output=True, text=True, timeout=20,
    )
    return out.stdout.split()


def build_actions(names: list[str]) -> list[dict]:
    """Each action: id, group, label, what it shows, demo.sh arguments."""
    a = [
        ("check", "Before", "Pre-flight check", "nodes, DataNodes, services, links", ["check"]),
        ("nodes", "Tour", "1 · Machines", "the three Kubernetes nodes", ["nodes"]),
        ("hdfs", "Tour", "2 · HDFS", "DataNodes and replicas", ["hdfs"]),
        ("services", "Tour", "3 · Services", "Kafka, MongoDB, dashboard pods", ["services"]),
        ("run1", "Run the batch", "1 machine", "main machine only", ["run", "1"]),
    ]
    for w in names:
        a.append((f"run2-{w}", "Run the batch", f"2 machines: main + {w}", f"main + {w}", ["run", "2", w]))
    a.append(("run3", "Run the batch", f"{len(names) + 1} machines", "every machine", ["run", str(len(names) + 1)]))
    for w in names:
        a.append((f"lose-{w}", "Break something", f"Kill executor on {w}", "mid-job, pod deleted", ["lose", w]))
    for w in names:
        a.append((f"unplug-{w}", "Break something", f"Unplug {w} mid-job", "mid-job: network cut for 120 s, comes back by itself", ["unplug", w, "120"]))
    for w in names:
        a.append((f"cut-{w}", "Break something", f"Cut {w}, no job", "network cut for 60 s: watch NotReady and the return", ["cut", w, "60"]))
    a += [
        ("rules", "What if", "Change a visit rule", "measured effect of each rule's number", ["rules"]),
        ("partitions", "What if", "Change partitions", "2 / 8 / 32 partitions, same hash", ["partitions"]),
        ("reset", "After", "Reset", "uncordon workers, clean debug pods", ["reset"]),
    ]
    return [{"id": i, "group": g, "label": l, "hint": h, "args": args} for i, g, l, h, args in a]


ACTIONS: list[dict] = []
lock = threading.Lock()
state: dict = {"seq": 0, "running": False, "action": None, "label": None, "started": None, "ended": None, "code": None, "lines": []}


def run(action: dict) -> None:
    env = dict(os.environ, TERM="dumb")
    p = subprocess.Popen(
        [str(DEMO), *action["args"]], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
        text=True, bufsize=1, env=env, start_new_session=True,
    )
    assert p.stdout is not None
    for line in p.stdout:
        with lock:
            state["lines"].append(ANSI.sub("", line.rstrip("\n")))
    code = p.wait()
    with lock:
        state.update(running=False, ended=time.time(), code=code)


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        origin = self.headers.get("Origin", "")
        if origin in ORIGINS:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Vary", "Origin")
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args) -> None:  # quiet
        pass

    def do_GET(self) -> None:
        if self.path == "/actions":
            return self._send(200, {"actions": [{k: v for k, v in a.items()} for a in ACTIONS]})
        if self.path.startswith("/state"):
            since = 0
            if "since=" in self.path:
                try:
                    since = max(0, int(self.path.split("since=", 1)[1].split("&")[0]))
                except ValueError:
                    since = 0
            with lock:
                body = {k: v for k, v in state.items() if k != "lines"}
                body["total"] = len(state["lines"])
                body["lines"] = state["lines"][since:]
            return self._send(200, body)
        self._send(404, {"error": "not found"})

    def do_POST(self) -> None:
        if self.headers.get("Origin", "") not in ORIGINS:
            return self._send(403, {"error": "only the dashboard page may start a step"})
        length = int(self.headers.get("Content-Length") or 0)
        try:
            wanted = json.loads(self.rfile.read(min(length, 4096)) or b"{}").get("id")
        except (ValueError, AttributeError):
            return self._send(400, {"error": "bad request"})
        if self.path != "/run":
            return self._send(404, {"error": "not found"})
        action = next((a for a in ACTIONS if a["id"] == wanted), None)
        if action is None:
            return self._send(400, {"error": "unknown step"})
        with lock:
            if state["running"]:
                return self._send(409, {"error": f"'{state['label']}' is still running"})
            state.update(seq=state["seq"] + 1, running=True, action=action["id"], label=action["label"],
                         started=time.time(), ended=None, code=None,
                         lines=[f"$ deploy/k3s/demo.sh {' '.join(action['args'])}"])
        threading.Thread(target=run, args=(action,), daemon=True).start()
        self._send(200, {"started": action["id"]})

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        origin = self.headers.get("Origin", "")
        if origin in ORIGINS:
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Access-Control-Allow-Methods", "GET, POST")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()


def main() -> int:
    ACTIONS.extend(build_actions(workers()))
    server = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"  demo buttons ready on 127.0.0.1:{PORT} ({len(ACTIONS)} steps); Ctrl+C to stop", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
