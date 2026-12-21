#!/usr/bin/env python3
"""COLAB-7496 canary 真跑 smoke（全离线 fixture + 真 CLI 子进程）。

验证：
  1. 生产源缺失时 --dry-run 返回 UNKNOWN(3)，绝不伪装 PASS；
  2. 真实 provider-status/relay-status 文件形状下，短窗口 live 采样可 PASS(0)；
  3. replay 31 个一分钟样本（跨度正好 1800s）PASS(0)；
  4. replay 最新样本 relay=3 -> FAIL(1)；
  5. replay 最新样本缺失 -> UNKNOWN(3)。
fixture 写在本次临时目录，不写生产状态、不读凭据。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def provider_doc(now: float, active: int = 4) -> dict:
    return {
        "provider": "colab",
        "kind": "leased",
        "updated_at": int(now),
        "backends": [
            {
                "name": f"colab-{chr(ord('a') + i)}",
                "state": "active",
                "health_ok": True,
                "sessions": {"active": 1, "max": 4},
            }
            for i in range(active)
        ],
        "events": [],
    }


def relay_doc(now: float, agents: int = 4) -> dict:
    return {
        "version": 1,
        "updated": int(now),
        "groups": [
            {
                "id": "18881",
                "enabled": True,
                "agents": agents,
                "members": [f"colab-{chr(ord('a') + i)}" for i in range(agents)],
                "backends": [f"colab-{chr(ord('a') + i)}" for i in range(max(1, agents))],
                "backend_states": [
                    {
                        "name": f"colab-{chr(ord('a') + i)}",
                        "addr": f"127.0.0.1:{8664 + i}",
                        "listen": True,
                        "error": "",
                    }
                    for i in range(max(1, agents))
                ],
            }
        ],
    }


def run(label: str, args: list[str], expect_rc: int) -> None:
    cmd = [sys.executable, "-m", "harness", "replenish-canary", *args]
    proc = subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True)
    print(f"## {label}")
    print("CMD:", " ".join(cmd))
    if proc.stdout.strip():
        print("STDOUT:", proc.stdout.strip())
    if proc.stderr.strip():
        print("STDERR:", proc.stderr.strip())
    print(f"RC={proc.returncode} EXPECT={expect_rc}")
    if proc.returncode != expect_rc:
        raise SystemExit(f"FAIL {label}: rc={proc.returncode} expect={expect_rc}")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="replenish-canary-smoke-") as td:
        d = Path(td)
        missing_provider = d / "missing-provider.json"
        missing_relay = d / "missing-relay.json"
        run(
            "dry-run missing sources -> UNKNOWN",
            [
                "--dry-run",
                "--provider-status",
                str(missing_provider),
                "--relay-status",
                str(missing_relay),
                "--json",
            ],
            3,
        )

        now = time.time()
        p = d / "provider-status" / "colab.json"
        r = d / "relay-status.json"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(provider_doc(now, 4)))
        r.write_text(json.dumps(relay_doc(now, 4)))
        run(
            "live short-window real files -> PASS",
            [
                "--provider-status",
                str(p),
                "--relay-status",
                str(r),
                "--interval",
                "0.05",
                "--window",
                "0.2",
                "--duration",
                "0.25",
                "--max-gap",
                "0.2",
                "--json",
            ],
            0,
        )

        base = 1_790_000_000.0
        pass_log = d / "pass-30min.jsonl"
        pass_log.write_text(
            "".join(
                json.dumps({"observed_at": base + i * 60, "active": 4, "relay": 4}) + "\n"
                for i in range(31)
            )
        )
        run("replay 30min all >=4 -> PASS", ["--replay", str(pass_log), "--json"], 0)

        fail_log = d / "fail-30min.jsonl"
        fail_log.write_text(
            "".join(
                json.dumps(
                    {
                        "observed_at": base + i * 60,
                        "active": 4,
                        "relay": 3 if i == 30 else 4,
                    }
                )
                + "\n"
                for i in range(31)
            )
        )
        run("replay latest relay=3 -> FAIL", ["--replay", str(fail_log), "--json"], 1)

        unknown_log = d / "unknown-30min.jsonl"
        unknown_log.write_text(
            "".join(
                json.dumps({"observed_at": base + i * 60, "active": 4, "relay": 4}) + "\n"
                for i in range(30)
            )
            + json.dumps({"observed_at": base + 30 * 60, "active": None, "relay": 4})
            + "\n"
        )
        run("replay latest unknown -> UNKNOWN", ["--replay", str(unknown_log), "--json"], 3)

    print("SMOKE_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
