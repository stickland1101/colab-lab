#!/usr/bin/env python3
"""Smoke: 真跑 ``harness/supply_watermark.py`` CLI 的归属判据。

用真实临时 relay-status.json 调 CLI（--json），覆盖：

* 含非 dict/str agent 行的 group → UNKNOWN，不按行数高估；
* ``agents`` 少于被指名池 → 没分到 agent 的池是 UNKNOWN，不是 0；
* 显式空行 + 指名池 → 仍是测到的 0；
* 全部是真行 → 正常归属。

断言读 CLI 的真实 stdout JSON；不碰网络/生产 relay/凭据。
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NOW = 1_790_000_000.0


def main() -> int:
    doc = {
        "version": 1,
        "updated": NOW,
        "groups": [
            # 坏行：整个 group 未知，不能数成 3 台。
            {"id": "bad-row", "agents": [{"backend": "colab-a"}, 123, "kaggle-x"]},
            # 只有 1 个 agent，却指名两个池：kaggle 不能被标成 observed=0。
            {"id": "one-agent", "agents": 1, "members": ["colab-a", "kaggle-x"]},
            # 显式 0 行 + 指名池：这是测到的 0。
            {"id": "explicit-zero", "agents": [], "members": ["colab-b"]},
            # 真行：按行归属。
            {"id": "real-rows", "agents": [{"backend": "colab-c"}, "kaggle-y"]},
        ],
    }
    with tempfile.TemporaryDirectory(prefix="supply-r7-smoke-") as td:
        relay = Path(td) / "relay-status.json"
        relay.write_text(json.dumps(doc, ensure_ascii=False), encoding="utf-8")
        cmd = [
            sys.executable,
            str(ROOT / "harness" / "supply_watermark.py"),
            "--relay-status",
            str(relay),
            "--now",
            str(NOW),
            "--json",
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        if proc.returncode != 0:
            print(proc.stdout, proc.stderr, sep="\n")
            return proc.returncode or 1
        out = json.loads(proc.stdout)

    pools = out["pools"]
    assert out["unknown_groups"] == 1, out
    assert pools["colab"] == {
        "pool": "colab",
        "relay_agents": 2,
        "relay_observed": True,
    }, pools
    assert pools["kaggle"] == {
        "pool": "kaggle",
        "relay_agents": 1,
        "relay_observed": True,
    }, pools
    assert pools["resident"]["relay_observed"] is False, pools
    errors = "\n".join(out["errors"])
    assert "非 object/str agent 行" in errors, errors
    assert "未分到 agent" in errors, errors
    print("SMOKE_OK")
    print(
        json.dumps(
            {
                "cmd_rc": 0,
                "unknown_groups": out["unknown_groups"],
                "observed_pools": out["observed_pools"],
                "errors": out["errors"],
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
