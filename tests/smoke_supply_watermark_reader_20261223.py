#!/usr/bin/env python3
"""Smoke: 真跑 ``python -m harness supply-watermark`` 读真实 SQLite 台账行。

不是单测桩：脚本先建一个带 schema v9 表结构的 bridge.db，插入真实
pool_watermark / relay_agents / supply_alerts 行，再以子进程启动 CLI，
解析它输出的 JSON。断言三池台数、mismatch/unknown 显式化、打开告警，
以及只读打开没有改 DB 字节或生成 -wal/-shm。

运行：``python3 tests/smoke_supply_watermark_reader_20261223.py``
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NOW = 1_790_000_000.0
NOW_MS = int(NOW * 1000)

SCHEMA = """
CREATE TABLE pool_watermark (
    sample_id INTEGER PRIMARY KEY AUTOINCREMENT,
    observed_at_ms INTEGER NOT NULL,
    pool TEXT NOT NULL,
    relay_agents INTEGER NOT NULL DEFAULT 0,
    relay_observed INTEGER NOT NULL DEFAULT 0,
    provider_active INTEGER NOT NULL DEFAULT 0,
    provider_observed INTEGER NOT NULL DEFAULT 0,
    active_minus_agents INTEGER NOT NULL DEFAULT 0,
    cooldown_until_max INTEGER NOT NULL DEFAULT 0,
    successor_state TEXT,
    telemetry_bytes INTEGER NOT NULL DEFAULT 0,
    telemetry_observed INTEGER NOT NULL DEFAULT 0,
    df_free_bytes INTEGER NOT NULL DEFAULT 0,
    df_observed INTEGER NOT NULL DEFAULT 0,
    UNIQUE(pool, observed_at_ms)
);
CREATE TABLE relay_agents (
    relay_agent_id TEXT PRIMARY KEY,
    relay_group_id TEXT NOT NULL,
    backend_id TEXT NOT NULL DEFAULT '',
    name TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'unknown',
    remote_addr TEXT NOT NULL DEFAULT '',
    version TEXT NOT NULL DEFAULT '',
    connected_at INTEGER NOT NULL DEFAULT 0,
    last_seen_at INTEGER NOT NULL DEFAULT 0,
    reason TEXT NOT NULL DEFAULT '',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    UNIQUE (relay_group_id, name)
);
CREATE TABLE supply_alerts (
    alert_id TEXT PRIMARY KEY,
    dedupe_key TEXT NOT NULL,
    rule TEXT NOT NULL,
    object TEXT NOT NULL,
    state TEXT NOT NULL,
    severity TEXT NOT NULL DEFAULT 'warn',
    opened_at_ms INTEGER NOT NULL,
    last_seen_at_ms INTEGER NOT NULL,
    closed_at_ms INTEGER NOT NULL DEFAULT 0,
    observed_value REAL NOT NULL DEFAULT 0,
    threshold_value REAL NOT NULL DEFAULT 0,
    summary TEXT NOT NULL DEFAULT '',
    updated_at_ms INTEGER NOT NULL
);
"""


def build_db(path: Path) -> None:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(SCHEMA)
        for pool, agents, provider_active, provider_observed in (
            ("colab", 2, 3, 1),
            ("kaggle", 1, 1, 1),
            ("resident", 0, 0, 0),
        ):
            conn.execute(
                "INSERT INTO pool_watermark(observed_at_ms,pool,relay_agents,"
                "relay_observed,provider_active,provider_observed,"
                "active_minus_agents,cooldown_until_max,successor_state) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    NOW_MS,
                    pool,
                    agents,
                    1,
                    provider_active,
                    provider_observed,
                    provider_active - agents,
                    0,
                    None,
                ),
            )
        for i, (name, pool) in enumerate(
            [("colab-a", "colab"), ("colab-b", "colab"), ("kaggle-a", "kaggle"), ("kaggle-b", "kaggle")]
        ):
            conn.execute(
                "INSERT INTO relay_agents(relay_agent_id,relay_group_id,name,"
                "last_seen_at,metadata_json) VALUES(?,?,?,?,?)",
                (
                    f"a{i}",
                    "18881",
                    name,
                    NOW_MS,
                    json.dumps({"by_pool": pool, "observed_at_ms": NOW_MS, "freshness": "fresh"}),
                ),
            )
        conn.execute(
            "INSERT INTO supply_alerts(alert_id,dedupe_key,rule,object,state,"
            "opened_at_ms,last_seen_at_ms,summary,updated_at_ms) "
            "VALUES(?,?,?,?,?,?,?,?,?)",
            ("al1", "pool_agents_low:colab", "pool_agents_low", "colab", "open", NOW_MS - 1000, NOW_MS, "colab low", NOW_MS),
        )
        conn.commit()
    finally:
        conn.close()


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="supply-reader-smoke-") as tmp:
        db = Path(tmp) / "bridge.db"
        build_db(db)
        before = hashlib.sha256(db.read_bytes()).hexdigest()
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "harness",
                "supply-watermark",
                "--db",
                str(db),
                "--now",
                str(NOW),
                "--json",
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONPATH": str(ROOT)},
            timeout=60,
        )
        assert proc.returncode == 0, (proc.returncode, proc.stdout, proc.stderr)
        doc = json.loads(proc.stdout)
        ledger = doc["ledger"]
        assert ledger["counts"] == {"colab": 2, "kaggle": 1, "resident": 0}, ledger
        assert ledger["status"] == "mismatch", ledger
        assert ledger["mismatched"] == ["kaggle"], ledger
        assert "resident" in ledger["unknown"], ledger
        assert len(ledger["open_alerts"]) == 1, ledger
        assert ledger["relay_agents"]["by_pool"] == {"colab": 2, "kaggle": 2}, ledger
        rows = {r["pool"]: r for r in ledger["reconcile"]["pools"]}
        assert rows["kaggle"]["delta"] == 1, rows
        after = hashlib.sha256(db.read_bytes()).hexdigest()
        assert before == after, "CLI 改了 DB 字节"
        assert sorted(p.name for p in db.parent.iterdir()) == ["bridge.db"], "CLI 生成了 sidecar"
        print("SMOKE_OK")
        print(json.dumps(ledger, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
