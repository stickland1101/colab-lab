#!/usr/bin/env python3
"""COLAB-7496 部署 canary 单测：口径、三态、30min 连续窗口。

全部离线：临时 provider-status/relay-status 文件 + JSONL replay，不碰生产状态。
"""

from __future__ import annotations

import json
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import replenish_canary as canary  # noqa: E402


def provider_doc(*, now: float, active: int = 4, updated_offset: float = 0.0) -> dict:
    backends = []
    for i in range(active):
        backends.append(
            {
                "name": f"colab-{chr(ord('a') + i)}",
                "state": "active",
                "health_ok": True,
                "sessions": {"active": 1, "max": 4},
            }
        )
    # 非 active 行不计数，防止把 starting/warm 混进 active。
    backends.append({"name": "colab-warm", "state": "starting", "health_ok": None})
    return {
        "provider": "colab",
        "kind": "leased",
        "updated_at": int(now + updated_offset),
        "backends": backends,
        "events": [],
    }


def relay_doc(*, now: float, colab_agents: int = 4, extra_members: list[str] | None = None) -> dict:
    members = [f"colab-{chr(ord('a') + i)}" for i in range(colab_agents)]
    members.extend(extra_members or [])
    return {
        "version": 1,
        "updated": int(now),
        "groups": [
            {
                "id": "18881",
                "enabled": True,
                "agents": colab_agents,
                "members": members,
                "backends": [f"colab-{chr(ord('a') + i)}" for i in range(max(1, colab_agents))],
                "backend_states": [
                    {
                        "name": f"colab-{chr(ord('a') + i)}",
                        "addr": f"127.0.0.1:{8664 + i}",
                        "listen": True,
                        "error": "",
                    }
                    for i in range(max(1, colab_agents))
                ],
            }
        ],
    }


class RelayAgentsTest(unittest.TestCase):
    def test_classify_matches_bridge_supply_pool_shape(self):
        self.assertEqual(canary._classify_supply_pool("colab-a"), "colab")
        self.assertEqual(canary._classify_supply_pool("kaggle-b"), "kaggle")
        self.assertEqual(canary._classify_supply_pool("modelscope-c"), "modelscope")
        self.assertEqual(canary._classify_supply_pool("resident-1"), "resident")

    def test_members_attribution_and_backend_remainder(self):
        # members 已够 agents：只按成员计，多余成员被截断。
        groups = [
            {
                "agents": 2,
                "members": ["colab-a", "colab-b", "colab-c"],
                "backends": ["colab-a", "colab-b", "colab-c"],
            }
        ]
        self.assertEqual(canary.relay_colab_agents(groups), 2)
        # members 只有 1 个，剩余 2 个按 backends 权重分配（colab 2 : kaggle 1）。
        groups = [
            {
                "agents": 3,
                "members": ["colab-a"],
                "backends": ["colab-a", "colab-b", "kaggle-x"],
            }
        ]
        self.assertEqual(canary.relay_colab_agents(groups), 3)
        # 无 backends 名时剩余归 resident，不猜成 colab。
        self.assertEqual(canary.relay_colab_agents([{"agents": 4, "members": []}]), 0)
        # agents=0 的 group 跳过；多 group 累加。
        self.assertEqual(
            canary.relay_colab_agents(
                [
                    {"agents": 0, "members": ["colab-a"]},
                    {"agents": 1, "members": ["colab-a"]},
                    {"agents": 2, "members": ["colab-b", "colab-c"]},
                ]
            ),
            3,
        )

    def test_malformed_groups_raise(self):
        with self.assertRaises(ValueError):
            canary.relay_colab_agents(None)
        with self.assertRaises(ValueError):
            canary.relay_colab_agents([{"agents": "4"}])
        with self.assertRaises(ValueError):
            canary.relay_colab_agents([{"agents": 4, "members": "colab-a"}])


class ObserveTest(unittest.TestCase):
    def setUp(self):
        self.now = 1_790_000_000.0
        self.td = tempfile.TemporaryDirectory(prefix="canary-test-")
        self.dir = Path(self.td.name)

    def tearDown(self):
        self.td.cleanup()

    def test_real_contract_files_yield_active_and_relay(self):
        p = self.dir / "colab.json"
        r = self.dir / "relay-status.json"
        p.write_text(json.dumps(provider_doc(now=self.now, active=4)))
        r.write_text(json.dumps(relay_doc(now=self.now, colab_agents=4)))
        active, err = canary.observe_provider_active(p, now=self.now + 10)
        relay, rerr = canary.observe_relay_agents(r, now=self.now + 10)
        self.assertEqual((active, err), (4, ""))
        self.assertEqual((relay, rerr), (4, ""))

    def test_missing_and_stale_are_unknown_not_zero(self):
        self.assertEqual(canary.observe_provider_active(self.dir / "nope.json", now=self.now)[0], None)
        self.assertEqual(canary.observe_relay_agents(self.dir / "nope.json", now=self.now)[0], None)
        p = self.dir / "stale-provider.json"
        r = self.dir / "stale-relay.json"
        p.write_text(json.dumps(provider_doc(now=self.now, updated_offset=-300)))
        r.write_text(json.dumps(relay_doc(now=self.now - 300)))
        self.assertIsNone(canary.observe_provider_active(p, now=self.now)[0])
        self.assertIsNone(canary.observe_relay_agents(r, now=self.now)[0])

    def test_fail_takes_precedence_over_unknown(self):
        state, reason = canary.classify_sample(
            active=4,
            relay=3,
            active_threshold=4,
            relay_threshold=4,
            active_error="",
            relay_error="",
        )
        self.assertEqual(state, "FAIL")
        self.assertIn("relay=3", reason)
        state, _ = canary.classify_sample(
            active=None,
            relay=3,
            active_threshold=4,
            relay_threshold=4,
            active_error="missing",
            relay_error="",
        )
        self.assertEqual(state, "FAIL")

    def test_dry_run_cli_reports_unknown_on_missing_files(self):
        rc = canary.main(
            [
                "--dry-run",
                "--provider-status",
                str(self.dir / "nope-provider.json"),
                "--relay-status",
                str(self.dir / "nope-relay.json"),
                "--json",
            ]
        )
        self.assertEqual(rc, canary.UNKNOWN_EXIT)

    def test_live_short_window_cli_passes_with_real_files(self):
        p = self.dir / "colab.json"
        r = self.dir / "relay-status.json"
        p.write_text(json.dumps(provider_doc(now=time.time(), active=4)))
        r.write_text(json.dumps(relay_doc(now=time.time(), colab_agents=4)))
        rc = canary.main(
            [
                "--provider-status",
                str(p),
                "--relay-status",
                str(r),
                "--interval",
                "0.03",
                "--window",
                "0.08",
                "--duration",
                "0.11",
                "--max-gap",
                "0.08",
                "--json",
            ]
        )
        self.assertEqual(rc, canary.PASS_EXIT)
        # 但只要 relay=3 就必须 FAIL。
        r.write_text(json.dumps(relay_doc(now=time.time(), colab_agents=3)))
        rc = canary.main(
            [
                "--provider-status",
                str(p),
                "--relay-status",
                str(r),
                "--interval",
                "0.02",
                "--window",
                "0.04",
                "--duration",
                "0.05",
                "--max-gap",
                "0.04",
                "--json",
            ]
        )
        self.assertEqual(rc, canary.FAIL_EXIT)


class EvaluateTest(unittest.TestCase):
    def test_exact_30min_contiguous_pass(self):
        base = 1_790_000_000.0
        samples = [
            {"observed_at": base + i * 60, "active": 4, "relay": 4, "state": "PASS"}
            for i in range(31)
        ]
        result = canary.evaluate_samples(samples, window_s=1800, max_gap_s=180)
        self.assertEqual(result["verdict"], "PASS")
        self.assertGreaterEqual(result["pass_streak_s"], 1800)

    def test_29min_not_enough_is_unknown(self):
        base = 1_790_000_000.0
        samples = [
            {"observed_at": base + i * 60, "active": 4, "relay": 4, "state": "PASS"}
            for i in range(30)  # 0..1740s = 29min
        ]
        result = canary.evaluate_samples(samples, window_s=1800, max_gap_s=180)
        self.assertEqual(result["verdict"], "UNKNOWN")
        self.assertIn("窗口不足", result["reason"])

    def test_gap_breaks_continuity(self):
        base = 1_790_000_000.0
        samples = (
            [
                {"observed_at": base + i * 60, "active": 4, "relay": 4, "state": "PASS"}
                for i in range(15)
            ]
            + [
                {"observed_at": base + 1800 + i * 60, "active": 4, "relay": 4, "state": "PASS"}
                for i in range(16)
            ]
        )
        result = canary.evaluate_samples(samples, window_s=1800, max_gap_s=180)
        self.assertEqual(result["verdict"], "UNKNOWN")

    def test_unknown_latest_is_unknown(self):
        base = 1_790_000_000.0
        samples = [
            {"observed_at": base + i * 60, "active": 4, "relay": 4, "state": "PASS"}
            for i in range(31)
        ]
        samples.append({"observed_at": base + 31 * 60, "active": None, "relay": 4, "state": "UNKNOWN"})
        result = canary.evaluate_samples(samples, window_s=1800, max_gap_s=180)
        self.assertEqual(result["verdict"], "UNKNOWN")

    def test_replay_cli_stdin_file(self):
        with tempfile.TemporaryDirectory(prefix="canary-replay-") as td:
            path = Path(td) / "samples.jsonl"
            base = 1_790_000_000.0
            with path.open("w", encoding="utf-8") as fh:
                for i in range(31):
                    fh.write(
                        json.dumps(
                            {"observed_at": base + i * 60, "active": 4, "relay": 4}
                        )
                        + "\n"
                    )
            rc = canary.main(["--replay", str(path), "--json"])
            self.assertEqual(rc, canary.PASS_EXIT)
            with path.open("w", encoding="utf-8") as fh:
                for i in range(31):
                    fh.write(
                        json.dumps(
                            {
                                "observed_at": base + i * 60,
                                "active": 4,
                                "relay": 3 if i == 30 else 4,
                            }
                        )
                        + "\n"
                    )
            rc = canary.main(["--replay", str(path), "--json"])
            self.assertEqual(rc, canary.FAIL_EXIT)


if __name__ == "__main__":
    unittest.main()
