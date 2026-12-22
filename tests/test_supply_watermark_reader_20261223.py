#!/usr/bin/env python3
"""统一供给台账只读 reader 的回归测试（Lane 20261223）。

口径与 bridge ``internal/supplyread`` 对齐：

* 只读打开统一 ``bridge.db``（``mode=ro&immutable=1``），不建 -wal/-shm，
  不改 DB 字节；
* DB/表/行缺失 => ``no_data``，数值字段 None，绝不合成 0；
* relay 未观测/超新鲜窗口 => ``stale``，数值省略（UNKNOWN）；
* 真实 0 是测量值，保留为 0；
* 台账 ``pool_watermark`` 与 ``relay_agents`` 真实行逐池对账，任一侧未知
  都显式 UNKNOWN，不折成 0。
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import supply_watermark as swm  # noqa: E402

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


def make_db(
    path: Path,
    watermark: list[dict],
    relay: list[dict] | None = None,
    alerts: list[dict] | None = None,
) -> Path:
    conn = sqlite3.connect(path)
    try:
        conn.executescript(SCHEMA)
        for row in watermark:
            conn.execute(
                "INSERT INTO pool_watermark(observed_at_ms,pool,relay_agents,"
                "relay_observed,provider_active,provider_observed,"
                "active_minus_agents,cooldown_until_max,successor_state) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    row.get("observed_at_ms", NOW_MS),
                    row["pool"],
                    row.get("relay_agents", 0),
                    int(bool(row.get("relay_observed", True))),
                    row.get("provider_active", 0),
                    int(bool(row.get("provider_observed", False))),
                    row.get("active_minus_agents", 0),
                    row.get("cooldown_until_max", 0),
                    row.get("successor_state"),
                ),
            )
        for i, row in enumerate(relay or []):
            conn.execute(
                "INSERT INTO relay_agents(relay_agent_id,relay_group_id,name,"
                "last_seen_at,metadata_json) VALUES(?,?,?,?,?)",
                (
                    f"a{i}",
                    "18881",
                    row["name"],
                    row.get("last_seen_at", NOW_MS),
                    json.dumps(row.get("metadata", {})),
                ),
            )
        for i, row in enumerate(alerts or []):
            conn.execute(
                "INSERT INTO supply_alerts(alert_id,dedupe_key,rule,object,state,"
                "opened_at_ms,last_seen_at_ms,summary,updated_at_ms) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (
                    f"al{i}",
                    row["dedupe_key"],
                    row["rule"],
                    row["object"],
                    row.get("state", "open"),
                    row.get("opened_at_ms", NOW_MS - 1000),
                    row.get("last_seen_at_ms", NOW_MS),
                    row.get("summary", "low"),
                    NOW_MS,
                ),
            )
        conn.commit()
    finally:
        conn.close()
    return path


class LedgerReaderTest(unittest.TestCase):
    def test_missing_db_is_no_data_never_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "missing.db"
            summary = swm.read_supply_ledger(missing, NOW)
            self.assertFalse(summary.available)
            view = summary.view("colab", NOW)
            self.assertEqual(view.status, swm.STATUS_NO_DATA)
            self.assertIsNone(view.relay_agents)
            self.assertFalse(missing.exists(), "reader 不能创建 DB")

    def test_latest_epoch_three_pools_and_real_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(
                Path(tmp) / "bridge.db",
                [
                    # 旧 epoch 不能覆盖最新 epoch。
                    {"observed_at_ms": NOW_MS - 60_000, "pool": "colab", "relay_agents": 9},
                    {"observed_at_ms": NOW_MS, "pool": "colab", "relay_agents": 2},
                    {"observed_at_ms": NOW_MS, "pool": "kaggle", "relay_agents": 0},
                    {
                        "observed_at_ms": NOW_MS,
                        "pool": "resident",
                        "relay_agents": 1,
                        "provider_active": 3,
                        "provider_observed": True,
                        "active_minus_agents": 2,
                    },
                ],
                alerts=[
                    {"dedupe_key": "k:colab", "rule": "pool_agents_low", "object": "colab"},
                    {"dedupe_key": "k:old", "rule": "x", "object": "y", "state": "closed"},
                ],
            )
            summary = swm.read_supply_ledger(db, NOW)
            self.assertTrue(summary.available)
            self.assertEqual(summary.observed_at_ms, NOW_MS)
            self.assertEqual(summary.view("colab", NOW).relay_agents, 2)
            # 真实 0 是测量值，不是缺失。
            kaggle = summary.view("kaggle", NOW)
            self.assertEqual(kaggle.status, swm.STATUS_OK)
            self.assertEqual(kaggle.relay_agents, 0)
            resident = summary.view("resident", NOW)
            self.assertEqual(resident.relay_agents, 1)
            self.assertEqual(resident.provider_active, 3)
            self.assertEqual(resident.active_minus_agents, 2)
            # 不在最新 epoch 的池是 no_data。
            self.assertEqual(summary.view("modelscope", NOW).status, swm.STATUS_NO_DATA)
            self.assertEqual(len(summary.open_alerts), 1)

    def test_stale_or_unobserved_never_serves_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(
                Path(tmp) / "bridge.db",
                [
                    {"observed_at_ms": NOW_MS - 301_000, "pool": "colab", "relay_agents": 4},
                    {"observed_at_ms": NOW_MS - 301_000, "pool": "kaggle", "relay_agents": 2, "relay_observed": False},
                ],
            )
            summary = swm.read_supply_ledger(db, NOW)
            old = summary.view("colab", NOW)
            self.assertEqual(old.status, swm.STATUS_STALE)
            self.assertIsNone(old.relay_agents)
            self.assertEqual(old.age_s, 301)
            unobserved = summary.view("kaggle", NOW)
            self.assertEqual(unobserved.status, swm.STATUS_STALE)
            self.assertIsNone(unobserved.relay_agents)

    def test_read_is_passive_no_sidecars_no_bytes_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(
                Path(tmp) / "bridge.db",
                [{"observed_at_ms": NOW_MS, "pool": "colab", "relay_agents": 1}],
            )
            before = hashlib.sha256(db.read_bytes()).hexdigest()
            before_stat = db.stat()
            swm.read_supply_ledger(db, NOW)
            swm.read_relay_agents(db, NOW)
            swm.supply_ledger_snapshot(db, NOW)
            after = hashlib.sha256(db.read_bytes()).hexdigest()
            self.assertEqual(before, after)
            self.assertEqual(before_stat.st_mtime_ns, db.stat().st_mtime_ns)
            self.assertEqual(sorted(p.name for p in db.parent.iterdir()), ["bridge.db"])


class RelayAgentsReaderTest(unittest.TestCase):
    def test_by_pool_counts_and_stale_unknown(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(
                Path(tmp) / "bridge.db",
                [],
                relay=[
                    {"name": "colab-a", "metadata": {"by_pool": "colab"}},
                    {"name": "colab-b", "metadata": {"by_pool": "colab"}},
                    {"name": "kaggle-x", "metadata": {"by_pool": "kaggle"}},
                ],
            )
            summary = swm.read_relay_agents(db, NOW)
            self.assertEqual(summary.status, swm.STATUS_OK)
            self.assertEqual(summary.by_pool, {"colab": 2, "kaggle": 1})
            self.assertEqual(summary.total, 3)

            stale_db = make_db(
                Path(tmp) / "stale.db",
                [],
                relay=[
                    {"name": "colab-a", "metadata": {"by_pool": "colab", "freshness": "stale"}},
                ],
            )
            stale = swm.read_relay_agents(stale_db, NOW)
            self.assertEqual(stale.status, swm.STATUS_STALE)
            self.assertEqual(stale.by_pool, {})
            self.assertIsNone(stale.pools["colab"].count)

    def test_no_rows_is_no_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(Path(tmp) / "bridge.db", [])
            self.assertEqual(swm.read_relay_agents(db, NOW).status, swm.STATUS_NO_DATA)


class ReconcileTest(unittest.TestCase):
    def test_mismatch_partial_and_missing_are_explicit(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = make_db(
                Path(tmp) / "bridge.db",
                [
                    {"observed_at_ms": NOW_MS, "pool": "colab", "relay_agents": 2},
                    {"observed_at_ms": NOW_MS, "pool": "kaggle", "relay_agents": 1},
                    {"observed_at_ms": NOW_MS, "pool": "resident", "relay_agents": 0},
                ],
                relay=[
                    {"name": "colab-a", "metadata": {"by_pool": "colab"}},
                    {"name": "colab-b", "metadata": {"by_pool": "colab"}},
                    {"name": "kaggle-a", "metadata": {"by_pool": "kaggle"}},
                    {"name": "kaggle-b", "metadata": {"by_pool": "kaggle"}},
                ],
            )
            ledger = swm.read_supply_ledger(db, NOW)
            agents = swm.read_relay_agents(db, NOW)
            rec = swm.reconcile_supply_agents(ledger, agents, NOW)
            self.assertEqual(rec["status"], swm.STATUS_MISMATCH)
            self.assertEqual(rec["mismatched"], ["kaggle"])
            self.assertEqual(rec["counts"], {"colab": 2, "kaggle": 1, "resident": 0})
            rows = {r["pool"]: r for r in rec["pools"]}
            self.assertEqual(rows["colab"]["status"], swm.STATUS_OK)
            self.assertEqual(rows["kaggle"]["delta"], 1)
            # resident 台账是真实 0，但没有 relay_agents 行：部分未知，
            # 不能把 relay 侧缺失当成 0。
            self.assertEqual(rows["resident"]["status"], swm.STATUS_PARTIAL)
            self.assertNotIn("relay_agents", rows["resident"])
            self.assertIn("resident", rec["unknown"])

    def test_all_missing_is_no_data(self):
        rec = swm.reconcile_supply_agents(
            swm.LedgerSummary(), swm.RelayAgentsSummary(), NOW
        )
        self.assertEqual(rec["status"], swm.STATUS_NO_DATA)
        self.assertEqual(rec["counts"], {})
        self.assertEqual(rec["unknown"], ["colab", "kaggle", "resident"])

    def test_aggregate_status_worst_wins(self):
        ok = swm.SupplyPoolView("colab", swm.STATUS_OK, relay_agents=1)
        stale = swm.SupplyPoolView("kaggle", swm.STATUS_STALE)
        missing = swm.SupplyPoolView("resident", swm.STATUS_NO_DATA)
        self.assertEqual(swm.aggregate_supply_status([ok, stale, missing]), swm.STATUS_STALE)
        self.assertEqual(swm.aggregate_supply_status([ok, missing]), swm.STATUS_NO_DATA)
        self.assertEqual(swm.aggregate_supply_status([ok]), swm.STATUS_OK)
        self.assertEqual(swm.aggregate_supply_status([], error="boom"), swm.STATUS_ERROR)


if __name__ == "__main__":
    unittest.main()
