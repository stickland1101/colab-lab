#!/usr/bin/env python3
"""合成状态冒烟：probe / acceptance / Kaggle 控制器各真跑一轮。

不触网、不读写生产状态。构造一个临时 ``bridge.db`` + ``relay-status.json`` +
``/v1/agents`` + ``provider-status/``，并在 127.0.0.1 起 8 个只读
``/v1/health`` 小服务（2 个 200、6 个 503），验证：

1. 三口径各自的数字与新鲜度判定（relay 121s：dash stale、controller fresh）；
2. 没有端口探活时结论必须是 UNKNOWN，不能猜；
3. 有端口探活时能判出 LEASES_STALE、colab 真供给下限 2 → P0；
4. 验收脚本：colab=2 持续 30min → FAIL(rc1)，colab=4 → PASS(rc0)，
   有采样断档/样本不足 → UNKNOWN(rc3)；
5. ``harness/kaggle_stagger_sim.py`` 用真实 ``KaggleLeaseController`` 跑一轮短仿真。

退出码 0 = 全部断言通过。
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROBE = ROOT / "scripts" / "probe_relay_supply_20261221.py"
ACCEPT = ROOT / "scripts" / "accept_relay_supply_20261221.py"
KAGGLE_SIM = ROOT / "harness" / "kaggle_stagger_sim.py"
NOW = 1_000_000_000.0
CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    CHECKS.append((name, bool(ok), detail))
    print(f"  [{'ok' if ok else 'FAIL'}] {name}" + (f" ({detail})" if detail else ""))


def run(cmd: list[str], *, timeout: float = 180.0) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        cmd, cwd=ROOT, capture_output=True, text=True, timeout=timeout
    )
    print(f"$ {' '.join(cmd)}")
    print(f"  rc={proc.returncode}")
    for line in (proc.stdout or "").splitlines():
        print(f"  | {line}")
    for line in (proc.stderr or "").splitlines()[-10:]:
        print(f"  ! {line}")
    return proc


class _Health(BaseHTTPRequestHandler):
    code = 503

    def do_GET(self) -> None:  # noqa: N802 - http.server 契约
        if self.path != "/v1/health":
            self.send_response(404)
            self.end_headers()
            return
        body = json.dumps(
            {"ok": self.code == 200, "role": "executor", "agents": 1 if self.code == 200 else 0}
        ).encode()
        self.send_response(self.code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args: object) -> None:
        return


def start_health(code: int) -> tuple[ThreadingHTTPServer, int]:
    handler = type(f"Health{code}_{id(object())}", (_Health,), {"code": code})
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, int(server.server_address[1])


def build_fixture(base: Path) -> dict[str, object]:
    # bridge.db：colab active=8、kaggle active=1，另有一条 starting 不进入 active。
    db = base / "bridge.db"
    con = sqlite3.connect(db)
    con.execute(
        """
        CREATE TABLE leases(
          lease_id TEXT PRIMARY KEY, request_id TEXT, kind TEXT, source TEXT,
          backend_id TEXT, backend TEXT, account TEXT, instance_id TEXT,
          provider TEXT, role TEXT, state TEXT, generation INTEGER,
          requested_at INTEGER, starting_at INTEGER, active_at INTEGER,
          draining_at INTEGER, lost_at INTEGER, stopped_at INTEGER,
          expires_at INTEGER, heartbeat_at INTEGER, updated_at INTEGER,
          relay_group TEXT, endpoint TEXT, reason TEXT, metadata_json TEXT
        )
        """
    )
    ms = lambda seconds_ago: int((NOW - seconds_ago) * 1000)  # noqa: E731
    rows = []
    for suffix in "abcdefgh":
        rows.append(
            (
                f"lease-colab-{suffix}", f"req-{suffix}", "colab", "leased",
                f"b-{suffix}", f"colab-{suffix}", "acct", f"inst-{suffix}",
                "colab", "active", "active", 1,
                ms(3600), ms(3500), ms(3000), None, None, None,
                int((NOW + 3600) * 1000), ms(30), ms(30), "colab", "", "", "{}",
            )
        )
    rows.append(
        (
            "lease-kaggle-1", "req-k1", "kaggle", "leased", "b-k1",
            "kaggle-balsercamps", "balsercamps", "inst-k1", "kaggle", "active",
            "active", 1, ms(3600), ms(3500), ms(3000), None, None, None,
            int((NOW + 3600) * 1000), ms(30), ms(30), "kaggle", "", "", "{}",
        )
    )
    rows.append(
        (
            "lease-colab-starting", "req-s1", "colab", "leased", "b-s1",
            "colab-i", "acct", "inst-s1", "colab", "warm", "starting", 1,
            ms(120), ms(60), None, None, None, None,
            int((NOW + 3600) * 1000), ms(5), ms(5), "colab", "", "", "{}",
        )
    )
    con.executemany(
        "INSERT INTO leases VALUES(" + ",".join("?" * 25) + ")", rows
    )
    con.commit()
    con.close()

    # 2 个健康端口 + 6 个 503 端口；relay-status 里逐 backend 写 addr。
    servers: list[ThreadingHTTPServer] = []
    ports: dict[str, int] = {}
    for suffix in "abcdefgh":
        code = 200 if suffix in "ab" else 503
        server, port = start_health(code)
        servers.append(server)
        ports[f"colab-{suffix}"] = port
    relay_status = base / "relay-status.json"
    relay_status.write_text(
        json.dumps(
            {
                "version": 1,
                "pid": 4242,
                "updated": NOW - 121,
                "groups": [
                    {
                        "id": "colab",
                        "listen": "127.0.0.1:18881",
                        "enabled": True,
                        "agents": 2,
                        "backend_states": [
                            {
                                "name": name,
                                "addr": f"127.0.0.1:{port}",
                                "listen": True,
                            }
                            for name, port in ports.items()
                        ],
                    },
                    {
                        "id": "kaggle",
                        "listen": "127.0.0.1:18882",
                        "enabled": True,
                        "agents": 2,
                        "backend_states": [
                            {"name": "kaggle-balsercamps", "listen": True}
                        ],
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    agents = base / "agents.json"
    agents.write_text(
        json.dumps(
            {
                "agents": [
                    {"name": "colab-a"},
                    {"name": "colab-b"},
                    {"name": "kaggle-balsercamps"},
                    {"name": "kaggle-balsercamps-2"},
                ],
                "count": 4,
                "enabled": True,
            }
        ),
        encoding="utf-8",
    )
    pdir = base / "provider-status"
    pdir.mkdir()
    (pdir / "kaggle.json").write_text(
        json.dumps(
            {
                "version": 1,
                "provider": "kaggle",
                "kind": "leased",
                "updated_at": NOW - 121,
                "backends": [
                    {
                        "name": "kaggle-balsercamps",
                        "instance_id": "inst-k1",
                        "state": "active",
                        "health_ok": True,
                        "lease": {"role": "active"},
                    },
                    {
                        "name": "kaggle-balsercamps-2",
                        "instance_id": "inst-k2",
                        "state": "starting",
                        "health_ok": False,
                        "lease": {"role": "warm"},
                    },
                ],
            }
        ),
        encoding="utf-8",
    )
    (pdir / "colab.json").write_text(
        json.dumps(
            {
                "version": 1,
                "provider": "colab",
                "kind": "leased",
                "updated_at": NOW - 10,
                "backends": [
                    {
                        "name": f"colab-{s}",
                        "instance_id": f"inst-{s}",
                        "state": "active",
                        "health_ok": s in "ab",
                        "lease": {"role": "active"},
                    }
                    for s in "abcdefgh"
                ],
            }
        ),
        encoding="utf-8",
    )
    return {
        "db": db,
        "relay_status": relay_status,
        "agents": agents,
        "provider_dir": pdir,
        "servers": servers,
    }


def write_samples(path: Path, colab: int, *, count: int = 31, step: float = 60.0) -> None:
    base = 1_700_000_000.0
    with open(path, "w", encoding="utf-8") as fh:
        for i in range(count):
            fh.write(
                json.dumps(
                    {"ts": base + i * step, "by_pool": {"colab": colab, "kaggle": 2}}
                )
                + "\n"
            )


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="relay-supply-1148-") as tmp:
        base = Path(tmp)
        fx = build_fixture(base)
        try:
            common = [
                sys.executable,
                str(PROBE),
                "--bridge-db",
                str(fx["db"]),
                "--relay-status",
                str(fx["relay_status"]),
                "--relay-agents",
                str(fx["agents"]),
                "--provider-status-dir",
                str(fx["provider_dir"]),
                "--now",
                str(NOW),
            ]
            print("== probe：无端口探活 ==")
            proc = run(common)
            out = proc.stdout
            check("probe rc=0", proc.returncode == 0, f"rc={proc.returncode}")
            check("leases colab=8 kaggle=1", "'colab': 8" in out and "'kaggle': 1" in out)
            check("relay agents by_pool colab2/kaggle2", "'colab': 2" in out and "'kaggle': 2" in out)
            check("relay 121s 同时 fresh(180) 与 dash_stale(120)", "fresh(<=180s)=True" in out and "dash_stale(>120s)=True" in out)
            check("kaggle provider-status stale", "provider-status kaggle" in out and "stale=True" in out)
            check("无探活 → UNKNOWN", "determination UNKNOWN" in out)
            check("不把 UNKNOWN 当 PASS", "verdict=PASS" not in out)

            print("== probe：端口探活（2×200 / 6×503）==")
            proc = run(common + ["--probe-health", "--health-timeout", "1"])
            out = proc.stdout
            check("probe+health rc=0", proc.returncode == 0, f"rc={proc.returncode}")
            check("判出 LEASES_STALE", "determination LEASES_STALE" in out)
            check("colab 真供给下限=2", "colab_supply_lower_bound=2" in out)
            check("colab P0=true", "colab_p0=True" in out)
            doc = json.loads(
                run(common + ["--probe-health", "--health-timeout", "1", "--json"]).stdout
            )
            recon = doc["reconcile"]
            check("zombie 6 台", len(recon["lease_only_zombie"]) == 6, str(sorted(recon["lease_only_zombie"])))
            check("health live 2 台", len(recon["health_live"]) == 2, str(recon["health_live"]))
            check("relay_only 含 kaggle-2", recon["relay_only"] == ["kaggle-balsercamps-2"], str(recon["relay_only"]))

            print("== acceptance：先失败 / 后通过 / 断档 UNKNOWN ==")
            fail_samples = base / "colab2.jsonl"
            pass_samples = base / "colab4.jsonl"
            gap_samples = base / "gap.jsonl"
            one_sample = base / "one.jsonl"
            write_samples(fail_samples, 2)
            write_samples(pass_samples, 4)
            with open(gap_samples, "w", encoding="utf-8") as fh:
                for ts, colab in ((0, 2), (60, 2), (120, 2), (1800, 2)):
                    fh.write(json.dumps({"ts": 1_700_000_000 + ts, "colab": colab}) + "\n")
            one_sample.write_text(json.dumps({"ts": 1_700_000_000, "colab": 2}) + "\n", encoding="utf-8")

            proc = run([sys.executable, str(ACCEPT), "--samples", str(fail_samples)])
            check("colab2 持续30min → FAIL rc1", proc.returncode == 1 and "verdict=FAIL" in proc.stdout, f"rc={proc.returncode}")
            proc = run([sys.executable, str(ACCEPT), "--samples", str(pass_samples)])
            check("colab4 → PASS rc0", proc.returncode == 0 and "verdict=PASS" in proc.stdout, f"rc={proc.returncode}")
            proc = run([sys.executable, str(ACCEPT), "--samples", str(gap_samples)])
            check("采样断档 → UNKNOWN rc3", proc.returncode == 3 and "verdict=UNKNOWN" in proc.stdout, f"rc={proc.returncode}")
            proc = run([sys.executable, str(ACCEPT), "--samples", str(one_sample)])
            check("单样本 → UNKNOWN rc3", proc.returncode == 3 and "verdict=UNKNOWN" in proc.stdout, f"rc={proc.returncode}")

            print("== 控制器：真实 KaggleLeaseController 短仿真 ==")
            proc = run(
                [
                    sys.executable,
                    str(KAGGLE_SIM),
                    "--hours",
                    "8",
                    "--warmup-h",
                    "2",
                    "--queue-h",
                    "1",
                    "--json",
                ],
                timeout=300,
            )
            check("kaggle_stagger_sim rc=0", proc.returncode == 0, f"rc={proc.returncode}")
            try:
                sim = json.loads(proc.stdout)
                check(
                    "仿真有在线数口径",
                    "online_min" in sim and "checks" in sim,
                    str(sorted(sim)[:8]),
                )
            except ValueError:
                check("仿真输出 JSON", False, "stdout 不是 JSON")
        finally:
            for server in fx["servers"]:  # type: ignore[union-attr]
                server.shutdown()
                server.server_close()
    failed = [name for name, ok, _ in CHECKS if not ok]
    print(f"SMOKE_RESULT={'PASS' if not failed else 'FAIL'} checks={len(CHECKS)} failed={len(failed)}")
    if failed:
        print("failed: " + ", ".join(failed))
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
