#!/usr/bin/env python3
"""Fail-first：relay agent 归属只认真实行，否则明示 UNKNOWN（不是 0）。

背景（COLAB-SUPPLY-R6 留下的开放低危）：``relay_agents_by_pool`` 对
``agents`` list 直接按 ``len(rows)`` 计数，非 dict/str 的坏行也会被算成一台；
同时只要池名出现在 ``members``/``backends``，即使它一个 agent 都没分到，
也会被标成 ``observed=0``。前者会高估供给、掩盖变薄；后者会把“没观测到”
误报成“测到 0 台”，两者都会误导补台决策。

本测试锁定新口径：

* agent 行不是 dict/str → 该 group **UNKNOWN**（不猜行数）；
* ``agents`` 少于被指名的池 → 没分到 agent 的池 **UNKNOWN**，不是 0；
* 显式 ``agents: 0`` 且指名了池 → 仍是“测到的 0”（R2/R6 的既有语义）；
* 全部是真行时 → 照常按行归属。
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import supply_watermark as swm  # noqa: E402

NOW = 1_790_000_000.0


def sample(groups: list) -> swm.SupplyWatermark:
    return swm.sample_watermark(groups, now=NOW, updated=NOW)


class RealRowOrUnknownTest(unittest.TestCase):
    def test_invalid_agent_row_keeps_group_unknown(self):
        s = sample([{"agents": [{"backend": "colab-a"}, 123, "kaggle-x"]}])
        self.assertIsNone(s.relay_agents("colab"))
        self.assertFalse(s.relay_observed("colab"))
        self.assertIsNone(s.relay_agents("kaggle"))
        self.assertFalse(s.relay_observed("kaggle"))
        self.assertEqual(s.unknown_groups, 1)
        self.assertTrue(any("agent 行" in e for e in s.errors), s.errors)

    def test_member_without_agent_is_unknown_not_zero(self):
        s = sample([{"agents": 1, "members": ["colab-a", "kaggle-x"]}])
        self.assertEqual(s.relay_agents("colab"), 1)
        self.assertTrue(s.relay_observed("colab"))
        self.assertIsNone(s.relay_agents("kaggle"))
        self.assertFalse(s.relay_observed("kaggle"))

    def test_explicit_zero_still_marks_named_pools_zero(self):
        s = sample([{"agents": 0, "members": ["colab-a", "kaggle-x"]}])
        self.assertEqual(s.relay_agents("colab"), 0)
        self.assertEqual(s.relay_agents("kaggle"), 0)
        self.assertTrue(s.relay_observed("colab"))
        self.assertTrue(s.relay_observed("kaggle"))

    def test_backend_without_share_is_unknown_not_zero(self):
        s = sample(
            [
                {
                    "agents": 2,
                    "members": ["colab-a"],
                    "backends": ["colab-a", "kaggle-x"],
                }
            ]
        )
        self.assertEqual(s.relay_agents("colab"), 2)
        self.assertTrue(s.relay_observed("colab"))
        self.assertIsNone(s.relay_agents("kaggle"))
        self.assertFalse(s.relay_observed("kaggle"))

    def test_real_rows_are_still_counted(self):
        s = sample([{"agents": [{"backend": "colab-a"}, "kaggle-x"]}])
        self.assertEqual(s.relay_agents("colab"), 1)
        self.assertEqual(s.relay_agents("kaggle"), 1)
        self.assertTrue(s.relay_observed("colab"))
        self.assertTrue(s.relay_observed("kaggle"))


if __name__ == "__main__":
    unittest.main()
