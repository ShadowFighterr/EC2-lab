#!/usr/bin/env python3
"""
Lab 2 — Replicated KV Store with Lamport Clocks (3 Nodes)
Standard library only
"""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib import request, parse
import argparse
import json
import threading
import time
from typing import Dict, Any, Tuple, List

# -----------------------------
# Global shared state
# -----------------------------
lock = threading.Lock()

NODE_ID = ""
PEERS: List[str] = []

LAMPORT = 0
STORE: Dict[str, Tuple[Any, int, str]] = {}

# Delay rules for Scenario A
DELAY_RULES = {
    # Example: ("A", "http://10.0.1.23:8002"): 2.0
}

# -----------------------------
# Lamport clock logic
# -----------------------------
def lamport_tick_local() -> int:
    global LAMPORT
    with lock:
        LAMPORT += 1
        return LAMPORT


def lamport_on_receive(received_ts: int) -> int:
    global LAMPORT
    with lock:
        LAMPORT = max(LAMPORT, received_ts) + 1
        return LAMPORT


def get_lamport() -> int:
    with lock:
        return LAMPORT


# -----------------------------
# Last-Writer-Wins logic
# -----------------------------
def apply_lww(key: str, value: Any, ts: int, origin: str) -> bool:
    with lock:
        cur = STORE.get(key)
        if cur is None:
            STORE[key] = (value, ts, origin)
            return True

        _, cur_ts, cur_origin = cur
        if ts > cur_ts or (ts == cur_ts and origin > cur_origin):
            STORE[key] = (value, ts, origin)
            return True

        return False


# -----------------------------
# Replication
# -----------------------------
def replicate_to_peers(key: str, value: Any, ts: int, origin: str,
                       retries: int = 2, timeout_s: float = 2.0) -> None:

    payload = json.dumps({
        "key": key,
        "value": value,
        "ts": ts,
        "origin": origin
    }).encode()

    headers = {"Content-Type": "application/json"}

    for peer in PEERS:
        url = peer.rstrip("/") + "/replicate"

        delay = DELAY_RULES.get((NODE_ID, peer), 0)
        if delay > 0:
            time.sleep(delay)

        for attempt in range(retries + 1):
            try:
                req = request.Request(url, data=payload,
                                      headers=headers, method="POST")
                with request.urlopen(req, timeout=timeout_s):
                    pass
                break
            except Exception as e:
                if attempt == retries:
                    print(f"[{NODE_ID}] replicate failed → {peer}: {e}")
                else:
                    time.sleep(0.3 * (attempt + 1))


# -----------------------------
# HTTP Handler
# -----------------------------
class Handler(BaseHTTPRequestHandler):

    def _send(self, code: int, obj: Dict[str, Any]):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path.startswith("/get"):
            qs = parse.urlparse(self.path).query
            key = parse.parse_qs(qs).get("key", [""])[0]

            with lock:
                entry = STORE.get(key)

            if entry is None:
                self._send(404, {
                    "ok": False,
                    "key": key,
                    "lamport": get_lamport()
                })
            else:
                value, ts, origin = entry
                self._send(200, {
                    "ok": True,
                    "key": key,
                    "value": value,
                    "ts": ts,
                    "origin": origin,
                    "lamport": get_lamport()
                })
            return

        if self.path.startswith("/status"):
            with lock:
                snapshot = {
                    k: {"value": v, "ts": ts, "origin": o}
                    for k, (v, ts, o) in STORE.items()
                }
            self._send(200, {
                "ok": True,
                "node": NODE_ID,
                "lamport": get_lamport(),
                "peers": PEERS,
                "store": snapshot
            })
            return

        self._send(404, {"ok": False})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length) or b"{}")

        if self.path == "/put":
            key = str(body.get("key", ""))
            value = body.get("value")

            ts = lamport_tick_local()
            applied = apply_lww(key, value, ts, NODE_ID)

            threading.Thread(
                target=replicate_to_peers,
                args=(key, value, ts, NODE_ID),
                daemon=True
            ).start()

            print(f"[{NODE_ID}] PUT {key}={value} ts={ts}")

            self._send(200, {
                "ok": True,
                "node": NODE_ID,
                "key": key,
                "ts": ts,
                "lamport": get_lamport()
            })
            return

        if self.path == "/replicate":
            key = body["key"]
            value = body["value"]
            ts = int(body["ts"])
            origin = body["origin"]

            new_clock = lamport_on_receive(ts)
            applied = apply_lww(key, value, ts, origin)

            print(f"[{NODE_ID}] RECV {key} ts={ts} → L={new_clock}")

            self._send(200, {
                "ok": True,
                "applied": applied,
                "lamport": get_lamport()
            })
            return

        self._send(404, {"ok": False})

    def log_message(self, *args):
        return


# -----------------------------
# Main
# -----------------------------
def main():
    global NODE_ID, PEERS

    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--host", default="0.0.0.0")
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--peers", default="")
    args = ap.parse_args()

    NODE_ID = args.id
    PEERS = [p for p in args.peers.split(",") if p]

    # Scenario A: delay A → C
    if NODE_ID == "A":
        for peer in PEERS:
            if peer.endswith(":8002"):
                DELAY_RULES[(NODE_ID, peer)] = 2.0

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"[{NODE_ID}] running on port {args.port}")
    server.serve_forever()


if __name__ == "__main__":
    main()
