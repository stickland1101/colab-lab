#!/usr/bin/env python3
"""真启动 smoke：InstaBox leased shadow 接线 + cooldown/relay 稳定性。

不是 unit：真的绑定本机 HTTP relay、真的由 ``routing_shadow`` CLI 子进程发
HTTP GET、真的落 decision log 与 shadow 切流出口，再读回校验。relay 只是本机
夹具；它不代表真实 InstaBox lane（真 lane 仍 UNKNOWN）。
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests" / "fixtures" / "instabox-shadow-20261223.json"
NOW = 1_800_000_000


class Relay(BaseHTTPRequestHandler):
    state: dict = {"status": 200, "body": b"{}"}

    def do_GET(self):  # noqa: N802
        state = type(self).state
        body = state["body"]
        if not isinstance(body, bytes):
            body = str(body).encode()
        self.send_response(int(state["status"]))
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def run_cli(candidates: Path, log: Path, out: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            sys.executable,
            str(ROOT / "harness" / "routing_shadow.py"),
            "--candidates",
            str(candidates),
            "--decision-log",
            str(log),
            "--shadow-out",
            str(out),
            "--now",
            str(NOW),
            "--trace",
            "SMOKE-INSTABOX-SHADOW",
            "--timeout-s",
            "2",
        ],
        capture_output=True,
        text=True,
        timeout=60,
    )


def read_back(log: Path, out: Path):
    rows = [json.loads(line) for line in log.read_text(encoding="utf-8").splitlines()]
    doc = json.loads(out.read_text(encoding="utf-8"))
    return rows, doc


def main() -> int:
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Relay)
    srv.daemon_threads = True
    thread = threading.Thread(target=srv.serve_forever, daemon=True)
    thread.start()
    tmp = Path(tempfile.mkdtemp(prefix="instabox-shadow-smoke-"))
    try:
        url = f"http://127.0.0.1:{srv.server_address[1]}/v1/health"
        fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
        entries = fixture["candidates"]
        entries[0]["url"] = url
        candidates = tmp / "candidates.json"
        candidates.write_text(json.dumps(entries), encoding="utf-8")

        # 1) relay 在线 + cooldown 生效：必须降到 shadow 出口，applied=false。
        Relay.state = {
            "status": 200,
            "body": json.dumps(
                {
                    "os": "linux",
                    "cooldown_until": NOW + 90,
                    "lease_remaining_s": 7200,
                    "failures": 1,
                    "spawn_success": 0.9,
                }
            ).encode(),
        }
        log1, out1 = tmp / "shadow-online.jsonl", tmp / "cutover-online.json"
        proc = run_cli(candidates, log1, out1)
        print(f"$ python3 harness/routing_shadow.py --candidates {candidates} ...")
        print(proc.stdout.strip())
        if proc.returncode != 0:
            print(proc.stderr.strip(), file=sys.stderr)
            return proc.returncode
        rows1, doc1 = read_back(log1, out1)
        ib_row = next(row for row in rows1 if row["candidate"] == "instabox-canary")
        online_ok = (
            doc1["mode"] == "shadow"
            and doc1["applied"] is False
            and doc1["cutover_exit"] == str(out1)
            and ib_row["source"] == "instabox"
            and "cooldown" in ib_row["downweight"]
            and ib_row["health"]["status"] == "online"
        )
        print(
            f"SMOKE online source={ib_row['source']} health={ib_row['health']['status']} "
            f"cooldown={'cooldown' in ib_row['downweight']} applied={doc1['applied']}"
        )
        if not online_ok:
            print("SMOKE-ONLINE=FAIL")
            return 1

        # 2) relay 503：同一候选必须被降权，绝不沿用上一次 online。
        Relay.state = {"status": 503, "body": b"{}"}
        log2, out2 = tmp / "shadow-503.jsonl", tmp / "cutover-503.json"
        proc = run_cli(candidates, log2, out2)
        if proc.returncode != 0:
            print(proc.stderr.strip(), file=sys.stderr)
            return proc.returncode
        rows2, doc2 = read_back(log2, out2)
        ib_row2 = next(row for row in rows2 if row["candidate"] == "instabox-canary")
        relay_ok = (
            ib_row2["health"]["status"] == "http-503"
            and "health_http-503" in ib_row2["downweight"]
            and doc2["applied"] is False
        )
        print(
            f"SMOKE relay503 health={ib_row2['health']['status']} "
            f"downweight={ib_row2['downweight']} applied={doc2['applied']}"
        )
        if not relay_ok:
            print("SMOKE-RELAY503=FAIL")
            return 1

        print("SMOKE rows=2+2 instabox_source=leased shadow_exit=applied_false")
        print("SMOKE-INSTABOX-SHADOW-PASS")
        return 0
    finally:
        srv.shutdown()
        srv.server_close()
        thread.join(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
