#!/usr/bin/env python3
"""租约热轮转决策层的离线测试（无网络、无线程、无真实 runtime）。"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import rotation as rot  # noqa: E402

NOW = 1_000_000.0
HOUR = 3600.0


def generous(**kw) -> rot.Budget:
    kw.setdefault("max_hours_24h", 8.0)
    kw.setdefault("max_hours_7d", 40.0)
    return rot.Budget(**kw)


def acc(slug: str, backend: str, **kw) -> rot.AccountView:
    kw.setdefault("budget", generous())
    return rot.AccountView(slug=slug, backend=backend, **kw)


def lease(
    lid: str,
    account: str,
    name: str,
    *,
    status: str = rot.ACTIVE,
    role: str = rot.ROLE_ACTIVE,
    **kw,
) -> rot.LeaseView:
    kw.setdefault("created", NOW - 10)
    kw.setdefault("started", NOW - 10)
    return rot.LeaseView(id=lid, account=account, name=name, status=status, role=role, **kw)


def cfg(**kw) -> rot.RotationConfig:
    kw.setdefault("enabled", True)
    # 既有轮转用例验证主动 drain/scale-in 语义；默认关闭由独立用例覆盖。
    kw.setdefault("proactive_reclaim", True)
    # 既有补位用例默认关闭错峰（它们验证的是“立即补位”语义）；错峰行为由
    # StaggerPlanTest 显式开启 DEFAULT_CREATE_STAGGER_S 覆盖。
    kw.setdefault("stagger_s", 0.0)
    return rot.RotationConfig(**kw)


class RotationPlanTest(unittest.TestCase):
    def test_default_config_is_disabled(self):
        p = rot.plan(
            NOW,
            rot.RotationConfig(),
            [acc("a", "colab-a")],
            [lease("L1", "a", "colab-a", expires_at=NOW + 60)],
        )
        self.assertEqual(p.actions, [])
        self.assertIn("disabled", p.reason)

    def test_disabled_does_nothing(self):
        p = rot.plan(
            NOW,
            cfg(enabled=False),
            [acc("a", "colab-a")],
            [lease("L1", "a", "colab-a", expires_at=NOW + 60)],
        )
        self.assertEqual(p.actions, [])
        self.assertIn("disabled", p.reason)

    def test_healthy_active_waits(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [lease("L1", "a", "colab-a", expires_at=NOW + 6 * HOUR)],
        )
        self.assertEqual(p.actions, [])
        self.assertIn("healthy", p.reason)

    def test_near_expiry_creates_warm_on_other_account(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [lease("L1", "a", "colab-a", expires_at=NOW + 600)],
        )
        self.assertEqual(len(p.actions), 1)
        a = p.actions[0]
        self.assertIsInstance(a, rot.CreateLease)
        self.assertEqual((a.account, a.backend, a.role), ("b", "colab-b", rot.ROLE_WARM))
        # generous budget：window 6h 全给，TTL = 6h（含 15m lead）
        self.assertAlmostEqual(a.ttl_s, 6 * HOUR)

    def test_default_budget_caps_ttl(self):
        # 默认 4h/24h：可服务 3h45m + 15m lead = 4h
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b", budget=rot.Budget())],
            [lease("L1", "a", "colab-a", expires_at=NOW + 600)],
        )
        a = p.actions[0]
        self.assertIsInstance(a, rot.CreateLease)
        self.assertAlmostEqual(a.ttl_s, 4 * HOUR)

    def test_does_not_pick_active_account(self):
        p = rot.plan(
            NOW, cfg(), [acc("a", "colab-a")], [lease("L1", "a", "colab-a", expires_at=NOW + 600)]
        )
        self.assertTrue(any(isinstance(a, rot.Alert) for a in p.actions))
        self.assertEqual(p.reason, "no successor account")

    def test_budget_exhausted_is_not_eligible(self):
        b = acc("b", "colab-b", usage=rot.Usage(hours_24h=3.5), budget=rot.Budget())
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), b],
            [lease("L1", "a", "colab-a", expires_at=NOW + 600)],
        )
        self.assertEqual(p.reason, "no successor account")
        row = next(r for r in p.candidates if r["slug"] == "b")
        self.assertFalse(row["ok"])
        self.assertIn("预算", row["reason"])

    def test_pick_account_rows_list_every_blocker_not_just_first(self):
        """候选行逐项列出全部不合格原因（冷却/退避/预算/槽位），不只第一项。"""
        held = lease("L1", "a", "colab-a", expires_at=NOW + 3600)
        a = acc(
            "a",
            "colab-a",
            cooldown_until=NOW + 120,
            backoff_until=NOW + 240,
            death_backoff_until=NOW + 360,
            short_claim_backoff_until=NOW + 60,
            last_used=NOW - 5,
            usage=rot.Usage(starts_24h=9, hours_24h=20.0, hours_7d=20.0),
            budget=rot.Budget(max_starts_24h=9, max_hours_24h=8.0, max_hours_7d=40.0),
        )
        _picked, rows = rot.pick_account(
            NOW,
            cfg(),
            [a],
            [held],
            exclude={"a"},
            exclude_reasons={"a": "当前 active，跳过"},
        )
        row = rows[0]
        self.assertFalse(row["ok"])
        self.assertEqual(row["reason"], "当前 active，跳过")
        blockers = [str(b) for b in row["blockers"]]
        for token in (
            "当前 active，跳过",
            "slot_held",
            "cooldown:120s",
            "backoff:240s",
            "death_backoff:360s",
            "short_claim:60s",
            "min_interval:25s",
            "budget_starts:9/9",
            "budget_hours:",
        ):
            self.assertTrue(
                any(item.startswith(token) for item in blockers), (token, blockers)
            )

    def test_exclude_reason_distinguishes_failed_window_from_active(self):
        """近期失败窗口排除不再伪装成“当前 active”：候选行写真实排除原因。"""
        active = lease("L1", "a", "colab-a", expires_at=NOW + 100)
        failed_warm = lease(
            "L2",
            "b",
            "colab-b",
            status=rot.LOST,
            role=rot.ROLE_WARM,
            finished=NOW - 30,
        )
        p = rot.plan(NOW, cfg(), [acc("a", "colab-a"), acc("b", "colab-b")], [active, failed_warm])
        self.assertIsNone(p.warm)
        row = next(r for r in p.candidates if r["slug"] == "b")
        self.assertFalse(row["ok"])
        self.assertEqual(row["reason"], "近期失败（warm 窗口内）")
        self.assertIn("近期失败（warm 窗口内）", row["blockers"])

    def test_no_warm_no_account_near_expiry_emits_fallback_rescue(self):
        exhausted = acc("b", "colab-b", usage=rot.Usage(hours_24h=3.5), budget=rot.Budget())
        leases = [lease("L1", "a", "colab-a", expires_at=NOW + 3500)]
        p = rot.plan(NOW, cfg(lead_s=3600), [acc("a", "colab-a"), exhausted], leases)
        self.assertIsNone(p.warm)
        self.assertEqual(p.reason, "no successor account")
        rescues = [a for a in p.actions if isinstance(a, rot.FallbackRescue)]
        self.assertEqual([(a.lease_id, a.backend) for a in rescues], [("L1", "colab-a")])
        self.assertTrue(
            any(isinstance(a, rot.Alert) and a.kind == "no_successor" for a in p.actions)
        )
        self.assertFalse(any(isinstance(a, rot.StopLease) for a in p.actions))

        # 控制器状态里已抢救过：同一租约下一轮（30s 后）不再发动作。
        p2 = rot.plan(
            NOW + 30,
            cfg(lead_s=3600),
            [acc("a", "colab-a"), exhausted],
            leases,
            rescued_leases={"L1"},
        )
        self.assertFalse(any(isinstance(a, rot.FallbackRescue) for a in p2.actions))

    def test_fallback_threshold_follows_lead_s(self):
        # 阈值复用 lead_s：把它调小后同样的剩余寿命不再触发兜底。
        exhausted = acc("b", "colab-b", usage=rot.Usage(hours_24h=3.5), budget=rot.Budget())
        p = rot.plan(
            NOW,
            cfg(lead_s=600),
            [acc("a", "colab-a"), exhausted],
            [lease("L1", "a", "colab-a", expires_at=NOW + 3500)],
        )
        self.assertEqual(p.actions, [])
        self.assertIn("healthy", p.reason)

    def test_cooldown_and_min_interval(self):
        cooling = acc("b", "colab-b", cooldown_until=NOW + 100)
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), cooling],
            [lease("L1", "a", "colab-a", expires_at=NOW + 600)],
        )
        self.assertEqual(p.reason, "no successor account")

        recent = acc("b", "colab-b", last_used=NOW - 5)
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), recent],
            [lease("L1", "a", "colab-a", expires_at=NOW + 600)],
        )
        self.assertEqual(p.reason, "no successor account")

    def test_warm_starting_waits(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", expires_at=NOW + 600),
                lease("L2", "b", "colab-b", status=rot.STARTING, role=rot.ROLE_WARM),
            ],
        )
        self.assertEqual(p.actions, [])
        self.assertEqual(p.reason, "warm starting")

    def test_ready_warm_marks_active_draining(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", expires_at=NOW + 600),
                lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        self.assertEqual(len(p.actions), 1)
        self.assertIsInstance(p.actions[0], rot.MarkDraining)
        self.assertEqual(p.actions[0].backend, "colab-a")

    def test_draining_waits_for_timeout(self):
        # P0-2：租约剩余 3000 秒（高于 drain_min_remaining_s=600 的硬上限线），
        # draining 仅 10 秒（未过 drain_timeout=300 的预期时长）→ 继续等，
        # 无动作、无告警。旧 fixture 的剩余 600 秒恰好撞上 expiry_cap，
        # 新语义下会直接交接，故把剩余寿命改到 3000 秒。
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease(
                    "L1",
                    "a",
                    "colab-a",
                    expires_at=NOW + 3000,
                    draining=True,
                    draining_since=NOW - 10,
                ),
                lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        self.assertEqual(p.actions, [])
        self.assertEqual(p.reason, "draining")

    def test_drain_complete_by_sessions_hands_off(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease(
                    "L1",
                    "a",
                    "colab-a",
                    expires_at=NOW + 600,
                    draining=True,
                    draining_since=NOW - 10,
                ),
                lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            ],
            active_sessions=0,
        )
        kinds = [type(a).__name__ for a in p.actions]
        self.assertEqual(kinds[:3], ["Promote", "StopLease", "ClearDraining"])
        self.assertEqual(p.actions[0].lease_id, "L2")
        self.assertEqual(p.actions[1].lease_id, "L1")

    # P0-2：drain_timeout 不再触发交接。本用例仍交接，原因是租约只剩 600 秒，
    # 已到 expiry_cap（expires_at - drain_min_remaining_s），与超时无关。
    # 旧名 test_drain_complete_by_timeout_hands_off。
    def test_drain_complete_by_expiry_cap_hands_off(self):
        p = rot.plan(
            NOW,
            cfg(drain_timeout_s=300),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease(
                    "L1",
                    "a",
                    "colab-a",
                    expires_at=NOW + 600,
                    draining=True,
                    draining_since=NOW - 301,
                ),
                lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        kinds = [type(a).__name__ for a in p.actions]
        self.assertIn("Promote", kinds)
        self.assertIn("StopLease", kinds)

    # P0-2 新增：drain_timeout_s 只作超期告警的预期时长，交接只看会话数
    # 归零或硬上限（drain_max_s / expiry_cap）。
    def _draining_plan(self, *, sessions, draining_since, expires_at, **cfg_kw):
        return rot.plan(
            NOW,
            cfg(**cfg_kw),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease(
                    "L1",
                    "a",
                    "colab-a",
                    expires_at=expires_at,
                    draining=True,
                    draining_since=draining_since,
                ),
                lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            ],
            active_sessions=sessions,
        )

    def test_drain_overdue_with_live_sessions_only_alerts(self):
        # 会话数 2、draining 2000 秒（过预期 1800、未过硬上限 3600）、租约
        # 还剩 3000 秒 → draining + draining_overdue 告警，不 Stop。
        p = self._draining_plan(
            sessions=2, draining_since=NOW - 2000, expires_at=NOW + 3000,
            drain_timeout_s=1800,
        )
        self.assertEqual(p.reason, "draining")
        self.assertEqual([type(a).__name__ for a in p.actions], ["Alert"])
        self.assertEqual(p.actions[0].kind, "draining_overdue")
        self.assertEqual(
            p.actions[0].message,
            "draining 超时未排空 lease=L1 backend=colab-a sessions=2",
        )

    def test_drain_past_max_hands_off_with_live_sessions(self):
        # 会话数 2、draining 3601 秒（过 drain_max_s=3600）→ handoff complete。
        p = self._draining_plan(
            sessions=2, draining_since=NOW - 3601, expires_at=NOW + 3000,
        )
        self.assertEqual(p.reason, "handoff complete")
        self.assertEqual(
            [type(a).__name__ for a in p.actions],
            ["Promote", "StopLease", "ClearDraining"],
        )

    def test_drain_near_expiry_hands_off_with_live_sessions(self):
        # 会话数 2、租约只剩 500 秒（低于 drain_min_remaining_s=600）→
        # expiry_cap 先到，handoff complete。
        p = self._draining_plan(
            sessions=2, draining_since=NOW - 10, expires_at=NOW + 500,
        )
        self.assertEqual(p.reason, "handoff complete")
        self.assertEqual(
            [type(a).__name__ for a in p.actions],
            ["Promote", "StopLease", "ClearDraining"],
        )

    def test_drain_unknown_sessions_only_alerts(self):
        # 会话数读不到（None）、draining 2000 秒 → 保守处理：draining +
        # 告警，不 Stop（只有硬上限能停）。
        p = self._draining_plan(
            sessions=None, draining_since=NOW - 2000, expires_at=NOW + 3000,
            drain_timeout_s=1800,
        )
        self.assertEqual(p.reason, "draining")
        self.assertEqual([type(a).__name__ for a in p.actions], ["Alert"])
        self.assertEqual(p.actions[0].kind, "draining_overdue")
        self.assertIn("sessions=None", p.actions[0].message)

    def test_drain_zero_sessions_hands_off_early(self):
        # 会话数 0、只 draining 10 秒 → 提前交接（by_count 回归锚）。
        p = self._draining_plan(
            sessions=0, draining_since=NOW - 10, expires_at=NOW + 3000,
        )
        self.assertEqual(p.reason, "handoff complete")
        self.assertEqual(
            [type(a).__name__ for a in p.actions],
            ["Promote", "StopLease", "ClearDraining"],
        )

    def test_failed_successor_cancels_draining(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [
                lease(
                    "L1",
                    "a",
                    "colab-a",
                    expires_at=NOW + 600,
                    draining=True,
                    draining_since=NOW - 10,
                ),
                lease("L2", "b", "colab-b", status=rot.FAILED, role=rot.ROLE_WARM),
            ],
        )
        kinds = [type(a).__name__ for a in p.actions]
        self.assertIn("ClearDraining", kinds)
        self.assertNotIn("StopLease", kinds)

    def test_active_lost_failover_to_ready_warm(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", status=rot.LOST, expires_at=NOW + 600),
                lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        kinds = [type(a).__name__ for a in p.actions]
        self.assertIn("Alert", kinds)
        self.assertIn("Promote", kinds)

    def test_active_lost_without_warm_emergency_creates(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [lease("L1", "a", "colab-a", status=rot.LOST, expires_at=NOW + 600)],
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual((creates[0].account, creates[0].role), ("b", rot.ROLE_ACTIVE))

    def test_stopped_lease_is_unassigned_after_grace(self):
        p = rot.plan(
            NOW,
            cfg(unassign_after_s=900),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", status=rot.STOPPED, finished=NOW - 901),
                lease("L2", "b", "colab-b", expires_at=NOW + 6 * HOUR),
            ],
        )
        self.assertTrue(any(isinstance(a, rot.UnassignLease) for a in p.actions))

        p2 = rot.plan(
            NOW,
            cfg(unassign_after_s=900),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", status=rot.STOPPED, finished=NOW - 100),
                lease("L2", "b", "colab-b", expires_at=NOW + 6 * HOUR),
            ],
        )
        self.assertFalse(any(isinstance(a, rot.UnassignLease) for a in p2.actions))

    def test_failed_warm_account_is_not_retried_as_successor(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", expires_at=NOW + 600),
                lease("L2", "b", "colab-b", status=rot.FAILED, role=rot.ROLE_WARM),
            ],
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(creates, [], "同一 tick 不能又在刚失败的账号上重试 warm")
        self.assertIn("no successor", p.reason)

    def test_failed_warm_account_is_not_retried_when_no_active(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [lease("L2", "b", "colab-b", status=rot.FAILED, role=rot.ROLE_WARM)],
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].account, "a")

    def test_stopped_active_is_replaced_not_drained(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a")],
            [lease("L1", "a", "colab-a", status=rot.STOPPED, expires_at=NOW + 600)],
        )
        self.assertIsNone(p.active)
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_ACTIVE)
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_unassign_skipped_when_account_has_new_live_lease(self):
        p = rot.plan(
            NOW,
            cfg(unassign_after_s=900),
            [acc("a", "colab-a")],
            [
                lease("L1", "a", "colab-a", status=rot.STOPPED, finished=NOW - 901),
                lease(
                    "L2", "a", "colab-a", status=rot.ACTIVE, created=NOW - 10, expires_at=NOW + 3600
                ),
            ],
        )
        self.assertFalse(
            any(isinstance(a, rot.UnassignLease) for a in p.actions),
            "新 lease 还在用这个账号时不能 unassign 旧 runtime",
        )

    def test_stopping_warm_is_not_counted_as_successor(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", expires_at=NOW + 600),
                lease("L2", "b", "colab-b", status=rot.STOPPING, role=rot.ROLE_WARM),
            ],
        )
        self.assertIsNone(p.warm)
        self.assertNotEqual(p.reason, "warm starting")

    def test_stuck_warm_emits_alert(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", expires_at=NOW + 6 * HOUR),
                lease(
                    "L2",
                    "b",
                    "colab-b",
                    status=rot.STARTING,
                    role=rot.ROLE_WARM,
                    created=NOW - 1000,
                    started=NOW - 1000,
                ),
            ],
        )
        self.assertTrue(
            any(isinstance(a, rot.Alert) and a.kind == "successor_stuck" for a in p.actions)
        )


def pool_cfg(**kw) -> rot.PoolConfig:
    kw.setdefault("enabled", True)
    return rot.PoolConfig(**kw)


def cfg_pool(**kw) -> rot.RotationConfig:
    pool_kw = kw.pop("pool", {})
    return cfg(pool=pool_cfg(**pool_kw), **kw)


def load_entry(
    *,
    load1: float | None = None,
    cpu: float | None = None,
    sessions: int | None = None,
    max_sessions: int | None = None,
    hot_ticks: int = 0,
    reject_ticks: int = 0,
    low_since: float | None = None,
    connections: int | None = None,
) -> dict:
    entry: dict = {"hot_ticks": hot_ticks, "reject_ticks": reject_ticks}
    if load1 is not None:
        entry["load1"] = load1
    if cpu is not None:
        entry["cpu"] = cpu
    if sessions is not None:
        entry["sessions"] = sessions
    if max_sessions is not None:
        entry["max_sessions"] = max_sessions
    if low_since is not None:
        entry["low_since"] = low_since
    if connections is not None:
        entry["connections"] = connections
    return entry


def pool_lease(lid: str, account: str, name: str, **kw) -> rot.LeaseView:
    kw.setdefault("status", rot.ACTIVE)
    # 默认“老成员”（expires_at - 11h 反推已活 1 小时）；新成员用例显式覆盖。
    kw.setdefault("expires_at", NOW + 36000)
    return lease(lid, account, name, role=rot.ROLE_POOL, **kw)


class PoolPlanTest(unittest.TestCase):
    """pool 扩容/缩容分支（纯决策、无网络）。"""

    def _active(self, **kw):
        kw.setdefault("expires_at", NOW + 6 * HOUR)
        return lease("L1", "a", "colab-a", **kw)

    def test_pool_disabled_by_default(self):
        self.assertFalse(rot.PoolConfig().enabled)
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [self._active()],
            backend_load={"colab-a": load_entry(load1=8, cpu=1, hot_ticks=9)},
        )
        self.assertEqual(p.actions, [], "pool 默认关闭时不能扩容")

    def test_pool_branch_skipped_without_backend_load(self):
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [self._active()],
            backend_load=None,
        )
        self.assertEqual(p.actions, [])
        self.assertIn("healthy", p.reason)

    def test_missing_backend_load_does_not_break_rotation(self):
        # 轮转临期仍要照常建 warm，即使 pool 拿不到负载信号。
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [self._active(expires_at=NOW + 600)],
            backend_load=None,
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_WARM)

    def test_scale_out_from_empty_pool_uses_active_load(self):
        # 池为空时看当前 active 的负载，否则 pool 永远无法从 0 扩起来。
        # min_serving=1：本用例只测负载触发，不测常驻容量下限。
        p = rot.plan(
            NOW,
            cfg_pool(pool={"min_serving": 1}),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [self._active()],
            backend_load={
                "colab-a": load_entry(load1=5, cpu=1, sessions=3, max_sessions=8, hot_ticks=3)
            },
        )
        self.assertEqual(p.reason, "pool scale out")
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(
            (creates[0].account, creates[0].backend, creates[0].role),
            ("b", "colab-b", rot.ROLE_POOL),
        )

    def test_scale_out_needs_consecutive_hot_ticks(self):
        p = rot.plan(
            NOW,
            cfg_pool(pool={"scale_out_ticks": 3}),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [self._active()],
            backend_load={"colab-a": load_entry(load1=9, cpu=1, hot_ticks=2)},
        )
        self.assertEqual(p.actions, [], "只热 2 个 tick 不能扩容")

    def test_scale_out_on_rejected_new_sessions(self):
        p = rot.plan(
            NOW,
            cfg_pool(pool={"min_serving": 1}),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [self._active()],
            backend_load={"colab-a": load_entry(load1=1, cpu=1, reject_ticks=2)},
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_POOL)

    def test_scale_out_any_pool_member_hot_is_enough(self):
        # OR 门：b 热、c 凉，不能因为 c 凉就否决扩容。
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b"),
            pool_lease("L3", "c", "colab-c"),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(pool={"min_serving": 1}),
            [
                acc("a", "colab-a"),
                acc("b", "colab-b"),
                acc("c", "colab-c"),
                acc("d", "colab-d"),
                acc("e", "colab-e"),
            ],
            leases,
            backend_load={
                "colab-b": load_entry(load1=9, cpu=1, hot_ticks=5),
                "colab-c": load_entry(load1=1, cpu=1, hot_ticks=0),
            },
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(
            [(c.account, c.backend, c.role) for c in creates], [("d", "colab-d", rot.ROLE_POOL)]
        )

    def test_scale_out_requires_a_hot_or_rejected_backend(self):
        # 两端都凉（< 7.5/核、无拒接）时不扩容，即使 hot_ticks 已攒够。
        leases = [self._active(), pool_lease("L2", "b", "colab-b")]
        p = rot.plan(
            NOW,
            cfg_pool(pool={"scale_out_load_per_cpu": 7.5}),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            leases,
            backend_load={
                "colab-b": load_entry(load1=1, cpu=1, hot_ticks=9, reject_ticks=0),
            },
        )
        self.assertEqual(p.actions, [])
        self.assertNotEqual(p.reason, "pool scale out")

    def test_scale_out_on_reject_while_other_backend_cool(self):
        # 拒接 OR 门：一个后端连续 2 tick 拒新会话即可扩容，另一端不热也照扩。
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b"),
            pool_lease("L3", "c", "colab-c"),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(pool={"scale_out_load_per_cpu": 7.5, "min_serving": 1}),
            [
                acc("a", "colab-a"),
                acc("b", "colab-b"),
                acc("c", "colab-c"),
                acc("d", "colab-d"),
                acc("e", "colab-e"),
            ],
            leases,
            backend_load={
                "colab-b": load_entry(load1=1, cpu=1, reject_ticks=2, hot_ticks=0),
                "colab-c": load_entry(load1=1, cpu=1, reject_ticks=0, hot_ticks=0),
            },
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual([(c.account, c.role) for c in creates], [("d", rot.ROLE_POOL)])

    def test_scale_out_yields_to_rotation_warm(self):
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [self._active(expires_at=NOW + 600)],
            backend_load={
                "colab-a": load_entry(load1=9, cpu=1, hot_ticks=9),
                "colab-b": load_entry(load1=9, cpu=1, hot_ticks=9),
            },
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual([c.role for c in creates], [rot.ROLE_WARM])
        self.assertNotEqual(p.reason, "pool scale out")

    def test_scale_out_blocked_while_pool_member_starting(self):
        leases = [self._active(), pool_lease("L2", "b", "colab-b", status=rot.STARTING)]
        p = rot.plan(
            NOW,
            cfg_pool(pool={"min_serving": 1}),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={"colab-b": load_entry(load1=9, cpu=1, hot_ticks=9)},
        )
        self.assertEqual(p.actions, [])

    def test_scale_out_not_capped_by_fixed_pool_size(self):
        # 没有固定 max_pool：上限是账号数 N-1（N=5 → 4 条服务租约），
        # 已有 2 个成员（旧口径的上限）仍可继续扩到第 3 个。
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b"),
            pool_lease("L3", "c", "colab-c"),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(pool={"min_serving": 1}),
            [
                acc("a", "colab-a"),
                acc("b", "colab-b"),
                acc("c", "colab-c"),
                acc("d", "colab-d"),
                acc("e", "colab-e"),
            ],
            leases,
            backend_load={
                "colab-b": load_entry(load1=9, cpu=1, hot_ticks=9),
                "colab-c": load_entry(load1=9, cpu=1, hot_ticks=9),
            },
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(
            [(c.account, c.backend, c.role) for c in creates], [("d", "colab-d", rot.ROLE_POOL)]
        )

    def test_scale_out_stops_when_accounts_exhausted(self):
        # 账号耗尽（active 1 + pool 2，无空闲号）= 池到自然上限，不再扩容。
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b"),
            pool_lease("L3", "c", "colab-c"),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            leases,
            backend_load={
                "colab-b": load_entry(load1=9, cpu=1, hot_ticks=9),
                "colab-c": load_entry(load1=9, cpu=1, hot_ticks=9),
            },
        )
        self.assertEqual(p.actions, [])

    def test_scale_out_budget_exhausted_no_create(self):
        exhausted = acc("b", "colab-b", usage=rot.Usage(hours_24h=3.5), budget=rot.Budget())
        exhausted_c = acc("c", "colab-c", usage=rot.Usage(hours_24h=3.5), budget=rot.Budget())
        p = rot.plan(
            NOW,
            cfg_pool(pool={"min_serving": 1}),
            [acc("a", "colab-a"), exhausted, exhausted_c],
            [self._active()],
            backend_load={"colab-a": load_entry(load1=9, cpu=1, hot_ticks=9)},
        )
        self.assertFalse(any(isinstance(a, rot.CreateLease) for a in p.actions))
        self.assertTrue(
            any(isinstance(a, rot.Alert) and a.kind == "pool_no_account" for a in p.actions)
        )

    def test_scale_out_no_idle_account_does_not_expand(self):
        # 唯一账号已经接 active：没有空闲号就是自然上限，静默不扩（不刷告警）。
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a")],
            [self._active()],
            backend_load={"colab-a": load_entry(load1=9, cpu=1, hot_ticks=9)},
        )
        self.assertEqual(p.actions, [])

    def test_scale_out_blocked_in_rotation_lead_window(self):
        p = rot.plan(
            NOW,
            cfg_pool(lead_s=3600),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [self._active(status=rot.STARTING)],
            backend_load={"colab-a": load_entry(load1=9, cpu=1, hot_ticks=9)},
        )
        self.assertEqual(p.actions, [])
        self.assertIn("lead", p.reason)

    def test_scale_in_picks_idlest_pool_member(self):
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b"),
            pool_lease("L3", "c", "colab-c"),
        ]
        low_since = NOW - 11 * 60
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            leases,
            backend_load={
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=1,
                    max_sessions=8,
                    low_since=low_since,
                    connections=0,
                ),
                "colab-c": load_entry(
                    load1=1.2,
                    cpu=1,
                    sessions=2,
                    max_sessions=8,
                    low_since=low_since,
                    connections=0,
                ),
            },
        )
        self.assertEqual(p.reason, "pool scale in")
        self.assertEqual(len(p.actions), 1)
        self.assertIsInstance(p.actions[0], rot.MarkDraining)
        self.assertEqual(p.actions[0].lease_id, "L2")

    def test_scale_in_requires_full_window(self):
        leases = [self._active(), pool_lease("L2", "b", "colab-b")]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=1,
                    max_sessions=8,
                    low_since=NOW - 5 * 60,
                    connections=0,
                )
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_scale_in_requires_sessions_below_half(self):
        leases = [self._active(), pool_lease("L2", "b", "colab-b")]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=4,
                    max_sessions=8,
                    low_since=NOW - 11 * 60,
                    connections=0,
                )
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_scale_in_skips_member_younger_than_30_minutes(self):
        # 06:36 建、06:47 停的那类租约：10 分钟低负载窗口刚到，寿命只有 10 分钟。
        leases = [
            self._active(),
            pool_lease(
                "L2", "b", "colab-b", expires_at=NOW - 600 + rot.POOL_LEASE_TTL_S
            ),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=1,
                    max_sessions=8,
                    low_since=NOW - 600,
                    connections=0,
                )
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_scale_in_skips_unknown_age(self):
        # expires_at 推算不到寿命时按未知、保守不缩，绝不猜。
        leases = [self._active(), pool_lease("L2", "b", "colab-b", expires_at=None)]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=1,
                    max_sessions=8,
                    low_since=NOW - 900,
                    connections=0,
                )
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_scale_in_blocked_while_active_hot(self):
        leases = [self._active(), pool_lease("L2", "b", "colab-b")]
        low_member = load_entry(
            load1=0.5, cpu=1, sessions=1, max_sessions=8, low_since=NOW - 900, connections=0
        )
        for active_entry in (
            load_entry(load1=9, cpu=1, hot_ticks=3, reject_ticks=0),
            load_entry(load1=1, cpu=1, hot_ticks=0, reject_ticks=2),
        ):
            p = rot.plan(
                NOW,
                cfg_pool(pool={"scale_out_load_per_cpu": 7.5}),
                [acc("a", "colab-a"), acc("b", "colab-b")],
                leases,
                backend_load={"colab-a": active_entry, "colab-b": low_member},
            )
            self.assertFalse(
                any(isinstance(a, rot.MarkDraining) for a in p.actions),
                f"active hot/rejecting must block scale-in: {active_entry}",
            )

    def test_scale_in_skips_member_with_live_connections(self):
        leases = [self._active(), pool_lease("L2", "b", "colab-b")]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=1,
                    max_sessions=8,
                    low_since=NOW - 900,
                    connections=2,
                )
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_scale_in_allows_old_idle_member_when_everything_cool(self):
        # 回归：全局都凉 < 1.5/核 超过 10 分钟、成员超 30 分钟寿命、无连接、
        # 会话数低于上限一半 → 正常 drain 一个成员。
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b", expires_at=NOW - 3600 + rot.POOL_LEASE_TTL_S),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(pool={"scale_out_load_per_cpu": 7.5}),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={
                "colab-a": load_entry(load1=1.0, cpu=1, hot_ticks=3, reject_ticks=0),
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=1,
                    max_sessions=8,
                    low_since=NOW - 11 * 60,
                    connections=0,
                ),
            },
        )
        self.assertEqual(p.reason, "pool scale in")
        self.assertEqual([a.lease_id for a in p.actions if isinstance(a, rot.MarkDraining)], ["L2"])

    def test_scale_in_waits_for_existing_drain(self):
        leases = [
            self._active(),
            pool_lease(
                "L2",
                "b",
                "colab-b",
                draining=True,
                draining_since=NOW - 10,
            ),
            pool_lease("L3", "c", "colab-c"),
        ]
        low_since = NOW - 11 * 60
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            leases,
            backend_load={
                "colab-b": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=0,
                    max_sessions=8,
                    low_since=low_since,
                    connections=2,
                ),
                "colab-c": load_entry(
                    load1=0.5,
                    cpu=1,
                    sessions=0,
                    max_sessions=8,
                    low_since=low_since,
                    connections=0,
                ),
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_pool_drain_stops_on_zero_connections(self):
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b", draining=True, draining_since=NOW - 10),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={"colab-b": load_entry(connections=0)},
        )
        self.assertEqual(p.reason, "pool drain complete")
        stops = [a for a in p.actions if isinstance(a, rot.StopLease)]
        self.assertEqual([a.lease_id for a in stops], ["L2"])

    def test_pool_drain_stops_after_timeout(self):
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b", draining=True, draining_since=NOW - 601),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(pool={"drain_timeout_s": 600}),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={"colab-b": load_entry(connections=5)},
        )
        self.assertTrue(any(isinstance(a, rot.StopLease) and a.lease_id == "L2" for a in p.actions))

    def test_pool_drain_waits_before_timeout(self):
        leases = [
            self._active(),
            pool_lease("L2", "b", "colab-b", draining=True, draining_since=NOW - 10),
        ]
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            leases,
            backend_load={"colab-b": load_entry(connections=5)},
        )
        self.assertFalse(any(isinstance(a, rot.StopLease) for a in p.actions))

    def test_pool_never_marks_active_draining(self):
        # active 低负载也不在缩容候选里。
        p = rot.plan(
            NOW,
            cfg_pool(),
            [acc("a", "colab-a")],
            [self._active()],
            backend_load={
                "colab-a": load_entry(
                    load1=0.1, cpu=1, sessions=0, max_sessions=8, low_since=NOW - 3600
                )
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))
        self.assertFalse(any(isinstance(a, rot.StopLease) for a in p.actions))

    def test_pool_leases_are_not_active_or_warm(self):
        pool = [pool_lease("L2", "b", "colab-b")]
        self.assertIsNone(rot._pick_active(pool))
        self.assertIsNone(rot._pick_warm(pool))
        self.assertEqual([item.id for item in rot._pick_pool(pool)], ["L2"])
        # plan 不会把 pool 租约误认成 active/warm，但没有 active 且无 warm
        # 时会直接接管健康的池租约（不再从零 bootstrap）。
        p = rot.plan(NOW, cfg_pool(), [acc("a", "colab-a")], pool, backend_load={})
        self.assertIsNone(p.active)
        self.assertEqual(p.reason, "adopt healthy pool")
        promotes = [a for a in p.actions if isinstance(a, rot.Promote)]
        self.assertEqual([a.lease_id for a in promotes], ["L2"])
        self.assertEqual([a for a in p.actions if isinstance(a, rot.CreateLease)], [])

    def test_no_active_adopts_healthy_pool(self):
        # 生产场景：role=active 全是 stopped（_pick_active 返回 None），
        # 无 warm，池里有健康租约 → 直接提升池租约，不 bootstrap。
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab", status=rot.STOPPED, expires_at=NOW - 100),
                pool_lease("L2", "b", "colab-b", expires_at=NOW + 2 * HOUR),
            ],
        )
        self.assertEqual(p.reason, "adopt healthy pool")
        promotes = [a for a in p.actions if isinstance(a, rot.Promote)]
        self.assertEqual([(a.lease_id, a.backend) for a in promotes], [("L2", "colab-b")])

    def test_no_active_without_healthy_pool_bootstraps(self):
        # 池租约正在 draining，不可接管 → 仍走 bootstrap（旧行为保留）。
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab", status=rot.STOPPED, expires_at=NOW - 100),
                pool_lease("L2", "b", "colab-b", draining=True, expires_at=NOW + 2 * HOUR),
            ],
        )
        self.assertEqual(p.reason, "bootstrap first lease")
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_ACTIVE)

    def test_active_lost_failover_to_healthy_pool(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [
                lease("L1", "a", "colab-a", status=rot.LOST, expires_at=NOW + 600),
                pool_lease("L2", "b", "colab-b", expires_at=NOW + 2 * HOUR),
            ],
        )
        self.assertEqual(p.reason, "failover to healthy pool")
        promotes = [a for a in p.actions if isinstance(a, rot.Promote)]
        self.assertEqual([a.lease_id for a in promotes], ["L2"])

    def test_pool_takeover_prefers_longest_remaining(self):
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [
                lease("L1", "a", "colab", status=rot.STOPPED, expires_at=NOW - 100),
                pool_lease("L2", "b", "colab-b", expires_at=NOW + 1 * HOUR),
                pool_lease("L3", "c", "colab-c", expires_at=NOW + 3 * HOUR),
            ],
        )
        promotes = [a for a in p.actions if isinstance(a, rot.Promote)]
        self.assertEqual([a.lease_id for a in promotes], ["L3"])


class UsageLedgerTest(unittest.TestCase):
    def test_rolling_24h_and_7d(self):
        led = rot.UsageLedger()
        led.record_runtime(NOW - 7200, NOW - 3600)  # 1h，24h 内
        led.record_runtime(NOW - 25 * HOUR - 1800, NOW - 25 * HOUR)  # 0.5h，24h 外
        led.record_runtime(NOW - 8 * 86400, NOW - 8 * 86400 + 3600)  # 8 天前，应淘汰
        u = led.snapshot(NOW)
        self.assertAlmostEqual(u.hours_24h, 1.0, places=6)
        self.assertAlmostEqual(u.hours_7d, 1.5, places=6)

    def test_boundary_bucket_is_prorated(self):
        # 桶 [0, 3600) 记满 1h；24h 窗口从 1800 开始，只应计入一半。
        led = rot.UsageLedger({0: 3600.0})
        u = led.snapshot(86400 + 1800)
        self.assertAlmostEqual(u.hours_24h, 0.5, places=6)

    def test_starts_24h(self):
        led = rot.UsageLedger()
        led.record_start(NOW - 1000)
        led.record_start(NOW - 25 * HOUR)
        u = led.snapshot(NOW)
        self.assertEqual(u.starts_24h, 1)

    def test_to_dict_roundtrip(self):
        led = rot.UsageLedger()
        led.record_runtime(NOW - 3600, NOW)
        led.record_start(NOW)
        clone = rot.UsageLedger.from_dict(led.to_dict())
        self.assertEqual(clone.to_dict(), led.to_dict())


class MinServingPlanTest(unittest.TestCase):
    """常驻双租约：min_serving 下限、常驻 warm、死亡同轮补位、缩容下限。"""

    def _accounts(self, n: int) -> list[rot.AccountView]:
        return [
            acc(f"acct{i}", f"colab-{chr(ord('a') + i)}", budget=generous())
            for i in range(n)
        ]

    def test_derive_min_serving_by_account_count(self):
        self.assertEqual(rot.derive_min_serving(0), 0)
        self.assertEqual(rot.derive_min_serving(1), 1)
        # N<=3 → 2，但上限 N-1：2 个账号只能跑 1 条（留 1 个做轮换/故障储备）。
        self.assertEqual(rot.derive_min_serving(2), 1)
        self.assertEqual(rot.derive_min_serving(3), 2)
        # N>=4 → ceil(N/2)，上限 N-1。
        self.assertEqual(rot.derive_min_serving(4), 2)
        self.assertEqual(rot.derive_min_serving(5), 3)
        self.assertEqual(rot.derive_min_serving(6), 3)
        self.assertEqual(rot.derive_min_serving(7), 4)
        self.assertEqual(rot.derive_min_serving(10), 5)

    def test_max_serving_leaves_one_account_reserve(self):
        self.assertEqual(rot.max_serving(6), 5)
        self.assertEqual(rot.max_serving(2), 1)
        self.assertEqual(rot.max_serving(0), 0)

    def test_explicit_min_serving_override_is_capped(self):
        cfg6 = cfg(pool=rot.PoolConfig(min_serving=5))
        self.assertEqual(rot.effective_min_serving(cfg6, 6), 5)
        cfg2 = cfg(pool=rot.PoolConfig(min_serving=5))
        self.assertEqual(rot.effective_min_serving(cfg2, 2), 1)
        self.assertEqual(rot.effective_min_serving(cfg(), 6), 3)

    def test_min_serving_creates_resident_warm(self):
        # 6 个账号 → floor=3：只有一条健康 active 时立刻建 warm（不看负载/lead）。
        p = rot.plan(
            NOW,
            cfg(),
            self._accounts(6),
            [lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR)],
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_WARM)
        self.assertEqual(creates[0].account, "acct1")
        # 口径：warm 此刻仍为 null，reason 只能报“缺口 + 创建中”，不得宣称已 resident warm。
        self.assertIn("min_serving unmet 1/3", p.reason)
        self.assertIn("warm 创建中", p.reason)
        self.assertNotIn("resident warm", p.reason)
        self.assertTrue(p.pool_state["gap"] > 0)
        self.assertFalse(p.pool_state["warm_present"])

    def test_pool_state_exposes_thinning_attribution(self):
        # 台数变薄时只看 serviceable/gap 分不清：N 变小、relay 掉线、bring-up
        # 卡住、退避饱和都会让 serviceable 降。这些归因输入必须随 last_plan
        # 落盘可巡检（不参与调度判定）。
        accounts = self._accounts(8)  # N=8 → floor=4, cap=7
        accounts[7] = acc("acct7", "colab-h", backoff_until=NOW + 300)
        p = rot.plan(
            NOW,
            cfg(),
            accounts,
            [
                lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
                lease(
                    "L2", "acct1", "colab-b", role=rot.ROLE_POOL, status=rot.STARTING,
                    started=NOW - 30, expires_at=NOW + 6 * HOUR,
                ),
                lease(
                    "L3", "acct2", "colab-c", role=rot.ROLE_POOL, status=rot.STARTING,
                    started=NOW - 600, expires_at=NOW + 6 * HOUR,
                ),
            ],
            unreachable_backends={"colab-a"},
        )
        self.assertEqual(p.pool_state["accounts"], 8)
        # 只有 colab-a 是 ACTIVE 且被可达性剔除；两条 pool 还在 STARTING
        # （READY 才算可服务）→ serviceable=0，被剔除的台数归因到 unreachable。
        self.assertEqual(p.pool_state["serviceable"], 0)
        self.assertEqual(p.pool_state["unreachable"], 1)
        # L2 刚起（30s）不算卡住；L3 已 600s > bringup_grace_s(120) 算卡住。
        self.assertEqual(p.pool_state["starting"], 2)
        self.assertEqual(p.pool_state["starting_stalled"], 1)
        self.assertEqual(p.pool_state["backoff_accounts"], 1)

    def test_min_serving_tops_up_pool_when_warm_ready(self):
        # active + READY warm = 2 < floor 3 → 同一 tick 建 pool 补到下限。
        p = rot.plan(
            NOW,
            cfg(pool=rot.PoolConfig(enabled=True)),
            self._accounts(6),
            [
                lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_WARM),
            ],
            backend_load={},
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual((creates[0].role, creates[0].account), (rot.ROLE_POOL, "acct2"))
        self.assertEqual(p.reason, "warm ready, active healthy + min_serving top-up")

    def test_min_serving_respects_service_cap(self):
        # 上限 N-1=3：active+warm+pool 已经 3 条，不再补。
        p = rot.plan(
            NOW,
            cfg(pool=rot.PoolConfig(enabled=True)),
            self._accounts(4),
            [
                lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_WARM),
                lease("L3", "acct2", "colab-c", role=rot.ROLE_POOL, expires_at=NOW + 36000),
            ],
            backend_load={},
        )
        self.assertEqual([a for a in p.actions if isinstance(a, rot.CreateLease)], [])

    def test_min_serving_without_account_alerts(self):
        # 剩下的账号刚死过（本轮不重选）：下限不足只能告警，不能凭空建租约。
        leased = [
            lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
            lease("L2", "acct1", "colab-b", role=rot.ROLE_POOL, status=rot.LOST),
            lease("L3", "acct2", "colab-c", role=rot.ROLE_POOL, status=rot.LOST),
        ]
        p = rot.plan(NOW, cfg(pool=rot.PoolConfig(enabled=True)), self._accounts(3), leased)
        kinds = [(type(a).__name__, getattr(a, "kind", "")) for a in p.actions]
        self.assertIn(("Alert", "min_serving_unmet"), kinds)

    def _lost_warm(self, slug: str, hold_s: float, **kw) -> rot.LeaseView:
        """一条已 lost 的 warm 租约；默认 created/finished 都在 ``hold_s`` 秒前。"""
        idx = int(slug.replace("acct", ""))
        kw.setdefault("created", NOW - hold_s - HOUR)
        kw.setdefault("finished", NOW - hold_s)
        kw.setdefault("started", kw["created"])
        return lease(
            f"Lold{idx}",
            slug,
            f"colab-{chr(ord('a') + idx)}",
            status=rot.LOST,
            role=rot.ROLE_WARM,
            **kw,
        )

    def test_stale_lost_warm_does_not_block_resident_warm_topup(self):
        # 复现 ROOTFIX-L1 部署缺陷：6 个账号各有一条 25 小时前就结束的 lost warm
        # 租约（历史 lost 租约长期留在租约存储里）。旧代码把 account 无条件塞进
        # exclude → 6 个候选全是「当前 active，跳过」，可服务 1 < min_serving 3
        # 却只报 min_serving_unmet，补位永远不发生。
        leases = [lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR)]
        leases += [self._lost_warm(f"acct{i}", 25 * HOUR) for i in range(6)]
        p = rot.plan(NOW, cfg(), self._accounts(6), leases)
        kinds = [(type(a).__name__, getattr(a, "kind", "")) for a in p.actions]
        self.assertNotIn(("Alert", "min_serving_unmet"), kinds)
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1, "历史 lost warm 不该阻断常驻 warm 补位")
        self.assertEqual(creates[0].role, rot.ROLE_WARM)
        self.assertIn(creates[0].account, {f"acct{i}" for i in range(1, 6)})

    def test_recently_lost_warm_is_still_excluded(self):
        # 窗口内刚 lost 的 warm 账号仍须排除：同一决策里立刻在同一个号上重试
        # 拉起会连续撞 412。
        leases = [
            lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
            self._lost_warm("acct1", 30.0),
        ]
        p = rot.plan(NOW, cfg(), self._accounts(6), leases)
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual([c.account for c in creates], ["acct2"])

    def test_lost_warm_without_finished_falls_back_to_created(self):
        # finished 未回填 → 用 created 判断“是否近期”。
        recent = [
            lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
            self._lost_warm("acct1", 20.0, created=NOW - 20, finished=None),
        ]
        self.assertIsNone(recent[1].finished)
        p = rot.plan(NOW, cfg(), self._accounts(6), recent)
        self.assertEqual(
            [c.account for c in p.actions if isinstance(c, rot.CreateLease)], ["acct2"]
        )
        # created 也是历史时间 → 落在窗口外，账号恢复可选。
        old = [
            lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
            self._lost_warm("acct1", 25 * HOUR, created=NOW - 25 * HOUR, finished=None),
        ]
        self.assertIsNone(old[1].finished)
        p2 = rot.plan(NOW, cfg(), self._accounts(6), old)
        self.assertEqual(
            [c.account for c in p2.actions if isinstance(c, rot.CreateLease)], ["acct1"]
        )
        # 两个时间戳都缺失：无法判断是否近期，保守按近期排除（不依赖控制器
        # 的 bring-up backoff 也能挡住同一决策里的立刻重试）。
        unknown = [
            lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
            lease(
                "L2",
                "acct1",
                "colab-b",
                status=rot.LOST,
                role=rot.ROLE_WARM,
                created=0.0,
                started=None,
                finished=None,
            ),
        ]
        p3 = rot.plan(NOW, cfg(), self._accounts(6), unknown)
        self.assertEqual(
            [c.account for c in p3.actions if isinstance(c, rot.CreateLease)], ["acct2"]
        )

    def test_exclude_window_boundary_is_half_open(self):
        # [0, window) 内排除；恰好等于窗口即视为窗口外（同一个 tick 的时钟
        # 抖动不会把账号永久锁死）。
        window = rot.FAILED_LEASE_EXCLUDE_S
        inside = [
            lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
            self._lost_warm("acct1", window - 1),
        ]
        p = rot.plan(NOW, cfg(), self._accounts(6), inside)
        self.assertEqual(
            [c.account for c in p.actions if isinstance(c, rot.CreateLease)], ["acct2"]
        )
        outside = [
            lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
            self._lost_warm("acct1", window),
        ]
        p2 = rot.plan(NOW, cfg(), self._accounts(6), outside)
        self.assertEqual(
            [c.account for c in p2.actions if isinstance(c, rot.CreateLease)], ["acct1"]
        )

    def test_failed_warm_exclude_window_matches_backoff_ceiling(self):
        # 界限必须与控制器 bring-up 退避的最后一档对齐：plan 层的排除不能比
        # 控制器退避更久（否则账号在被退避放行后还被 plan 压着），也不能明显
        # 更短（否则同一号在退避窗口内被反复重选）。
        import rotation_controller as ctl  # noqa: PLC0415 — 只为对齐常量

        self.assertEqual(rot.FAILED_LEASE_EXCLUDE_S, ctl.BACKOFF_SCHEDULE_S[-1])

    def test_successor_failed_alert_reports_latest_failure(self):
        # 告警语义不变（仍然报，且只报最近一条），只是不再取决于租约存储顺序。
        stale = self._lost_warm("acct1", 25 * HOUR)
        fresh = lease(
            "L3",
            "acct2",
            "colab-c",
            status=rot.FAILED,
            role=rot.ROLE_WARM,
            created=NOW - 120,
            started=NOW - 120,
            finished=NOW - 60,
        )
        p = rot.plan(
            NOW,
            cfg(),
            self._accounts(6),
            [lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR), fresh, stale],
        )
        alerts = [
            a for a in p.actions if isinstance(a, rot.Alert) and a.kind == "successor_failed"
        ]
        self.assertEqual(len(alerts), 1)
        self.assertIn("L3", alerts[0].message)
        # 只有历史失败时也不能把告警弄没（窗口化只作用于账号排除）。
        p2 = rot.plan(
            NOW,
            cfg(),
            self._accounts(6),
            [lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR), stale],
        )
        self.assertTrue(
            any(isinstance(a, rot.Alert) and a.kind == "successor_failed" for a in p2.actions)
        )

    def test_scale_in_never_breaks_min_serving(self):
        # 显式 floor=3：active+warm+pool=3 条低负载也不许缩（缩完只剩 2 条）。
        p = rot.plan(
            NOW,
            cfg(pool=rot.PoolConfig(enabled=True, min_serving=3, scale_in_minutes=10)),
            self._accounts(4),
            [
                lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_WARM),
                pool_lease("L3", "acct2", "colab-c"),
            ],
            backend_load={
                name: load_entry(
                    load1=0.1,
                    cpu=4,
                    sessions=0,
                    max_sessions=8,
                    low_since=NOW - 3600,
                    connections=0,
                )
                for name in ("colab-a", "colab-b", "colab-c")
            },
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))
        self.assertNotEqual(p.reason, "pool scale in")

    def test_scale_in_allowed_down_to_min_serving(self):
        # floor=2、serving=3：缩一台到 2 正好是下限，允许。
        p = rot.plan(
            NOW,
            cfg(pool=rot.PoolConfig(enabled=True, min_serving=2, scale_in_minutes=10)),
            self._accounts(4),
            [
                lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_WARM),
                pool_lease("L3", "acct2", "colab-c"),
            ],
            backend_load={
                name: load_entry(
                    load1=0.1,
                    cpu=4,
                    sessions=0,
                    max_sessions=8,
                    low_since=NOW - 3600,
                    connections=0,
                )
                for name in ("colab-a", "colab-b", "colab-c")
            },
        )
        self.assertTrue(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_warm_ready_active_healthy_beyond_lead_does_not_drain(self):
        # 关键正确性：常驻 warm READY + active 健康 + remaining > lead_s → 不 draining。
        p = rot.plan(
            NOW,
            cfg(lead_s=3600),
            self._accounts(6),
            [
                lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        self.assertFalse(any(isinstance(a, rot.MarkDraining) for a in p.actions))
        self.assertTrue(p.reason.startswith("warm ready, active healthy"))

    def test_warm_ready_degraded_active_drains(self):
        # active degraded（探活不健康）属于可交接：即使 remaining 很长也 draining。
        p = rot.plan(
            NOW,
            cfg(lead_s=3600),
            self._accounts(6),
            [
                lease("L1", "acct0", "colab-a", expires_at=NOW + 6 * HOUR, degraded=True),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        self.assertTrue(any(isinstance(a, rot.MarkDraining) for a in p.actions))

    def test_active_lost_same_tick_failover_and_backfill(self):
        # active LOST 的同一 tick：接管 READY warm + 补回后备 warm（同轮双动作）。
        p = rot.plan(
            NOW,
            cfg(),
            self._accounts(6),
            [
                lease("L1", "acct0", "colab-a", status=rot.LOST),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        kinds = [type(a).__name__ for a in p.actions]
        self.assertIn("Promote", kinds)
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_WARM)
        self.assertEqual(creates[0].account, "acct2")

    def test_active_lost_adopts_pool_and_backfills(self):
        p = rot.plan(
            NOW,
            cfg(pool=rot.PoolConfig(enabled=True)),
            self._accounts(6),
            [
                lease("L1", "acct0", "colab-a", status=rot.LOST),
                lease("L2", "acct1", "colab-b", role=rot.ROLE_POOL, expires_at=NOW + 36000),
            ],
            backend_load={},
        )
        kinds = [type(a).__name__ for a in p.actions]
        self.assertIn("Promote", kinds)
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual([c.role for c in creates], [rot.ROLE_WARM])

    def test_backoff_account_is_skipped(self):
        accounts = self._accounts(6)
        accounts[1] = rot.AccountView(
            slug="acct1", backend="colab-b", budget=generous(), backoff_until=NOW + 120
        )
        p = rot.plan(
            NOW,
            cfg(),
            accounts,
            [lease("L1", "acct0", "colab-a", expires_at=NOW + 600)],
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].account, "acct2")
        row = next(r for r in p.candidates if r["slug"] == "acct1")
        self.assertFalse(row["ok"])
        self.assertIn("退避", row["reason"])

    def test_backoff_accounts_do_not_lock_free_accounts(self):
        # 3 个账号 bring-up 退避中（现网快照同量级），其余空闲：退避逐账号生效，
        # 不得把全池锁死；补位仍选退避外账号。
        accounts = [acc(f"acct{i}", f"colab-{chr(ord('a') + i)}") for i in range(6)]
        for i in range(3):
            accounts[i] = rot.AccountView(
                slug=f"acct{i}",
                backend=f"colab-{chr(ord('a') + i)}",
                budget=generous(),
                backoff_until=NOW + 900,
                backoff_failures=2,
            )
        p = rot.plan(
            NOW,
            cfg(),
            accounts,
            [lease("L1", "acct0", "colab-a", expires_at=NOW + 600)],
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertNotIn(creates[0].account, {"acct0", "acct1", "acct2"})
        for slug in ("acct1", "acct2"):
            row = next(r for r in p.candidates if r["slug"] == slug)
            self.assertFalse(row["ok"])
            self.assertIn("退避", row["reason"])

    def test_budget_warning_thresholds(self):
        over_hours = acc(
            "a",
            "colab-a",
            usage=rot.Usage(hours_24h=7.5),
            budget=rot.Budget(max_hours_24h=10.0, max_hours_7d=100.0, max_starts_24h=8),
        )
        over_starts = acc(
            "b",
            "colab-b",
            usage=rot.Usage(starts_24h=7),
            budget=rot.Budget(max_hours_24h=10.0, max_hours_7d=100.0, max_starts_24h=8),
        )
        healthy = acc("c", "colab-c", budget=rot.Budget(max_hours_24h=10.0, max_starts_24h=8))
        warnings = rot.budget_warnings(NOW, [over_hours, over_starts, healthy])
        self.assertEqual([w.kind for w in warnings], ["budget_warning", "budget_warning"])
        self.assertIn("acct" if False else "账号 a", warnings[0].message)
        self.assertIn("账号 b", warnings[1].message)

    def test_serviceable_leases_counts_only_ready_serving_roles(self):
        rows = [
            lease("L1", "a", "colab-a"),
            lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            lease("L3", "c", "colab-c", role=rot.ROLE_POOL),
            lease("L4", "d", "colab-d", status=rot.STARTING, role=rot.ROLE_WARM),
            lease("L5", "e", "colab-e", status=rot.LOST),
            lease("L6", "f", "colab-f", status=rot.STOPPED),
        ]
        self.assertEqual([l.id for l in rot.serviceable_leases(rows)], ["L1", "L2", "L3"])


class StaggerPlanTest(unittest.TestCase):
    """COLAB-PAIR-DEATH：active/warm 创建错峰，避免成对同生同死。"""

    def _accounts(self, n: int = 6) -> list[rot.AccountView]:
        return [
            acc(f"acct{i}", f"colab-{chr(ord('a') + i)}", budget=generous())
            for i in range(n)
        ]

    def _cfg(self, **kw) -> rot.RotationConfig:
        kw.setdefault("stagger_s", rot.DEFAULT_CREATE_STAGGER_S)
        return cfg(**kw)

    @staticmethod
    def _creates(p: rot.Plan) -> list[rot.CreateLease]:
        return [a for a in p.actions if isinstance(a, rot.CreateLease)]

    def test_young_active_delays_warm_creation(self):
        # 达标（3/3）且 active 10min 前 READY、warm=null：不立刻成对创建，等满 30min。
        # 低于 min_serving 时错峰不挡补位，由 test_stagger_released_below_min_serving 覆盖。
        p = rot.plan(
            NOW,
            self._cfg(),
            self._accounts(),
            [
                lease("L1", "acct0", "colab-a", started=NOW - 600, expires_at=NOW + 6 * HOUR),
                lease(
                    "L2",
                    "acct1",
                    "colab-b",
                    role=rot.ROLE_POOL,
                    started=NOW - 600,
                    expires_at=NOW + 6 * HOUR,
                ),
                lease(
                    "L3",
                    "acct2",
                    "colab-c",
                    role=rot.ROLE_POOL,
                    started=NOW - 600,
                    expires_at=NOW + 6 * HOUR,
                ),
            ],
        )
        self.assertEqual(self._creates(p), [])
        self.assertEqual(p.pool_state["top_up"], rot.ROLE_WARM)
        self.assertEqual(p.pool_state["top_up_blocked"], "stagger")
        self.assertAlmostEqual(p.pool_state["stagger_wait_s"], 1200.0)
        self.assertIn("错峰等待", p.reason)
        self.assertNotIn("warm 创建中", p.reason)

    def test_warm_created_after_stagger_window(self):
        # active 已 31min：错峰窗口已满，允许立即补 warm。
        p = rot.plan(
            NOW,
            self._cfg(),
            self._accounts(),
            [lease("L1", "acct0", "colab-a", started=NOW - 1860, expires_at=NOW + 6 * HOUR)],
        )
        creates = self._creates(p)
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_WARM)
        self.assertNotEqual(creates[0].account, "acct0")

    def test_stagger_disabled_restores_immediate_topup(self):
        p = rot.plan(
            NOW,
            cfg(stagger_s=0.0),
            self._accounts(),
            [lease("L1", "acct0", "colab-a", started=NOW - 10, expires_at=NOW + 6 * HOUR)],
        )
        creates = self._creates(p)
        self.assertEqual([c.role for c in creates], [rot.ROLE_WARM])
        self.assertNotEqual(p.pool_state.get("top_up_blocked"), "stagger")

    def test_stagger_never_delays_first_lease_when_pool_zero(self):
        # 池归零：第一条 active 必须立即创建，错峰不参与。
        p = rot.plan(NOW, self._cfg(), self._accounts(), [])
        creates = self._creates(p)
        self.assertEqual([c.role for c in creates], [rot.ROLE_ACTIVE])
        self.assertEqual(p.reason, "bootstrap first lease")

    def test_stagger_released_when_active_degraded_or_near_expiry(self):
        for kwargs in (
            {"degraded": True, "expires_at": NOW + 6 * HOUR},
            {"expires_at": NOW + 600},
        ):
            with self.subTest(**kwargs):
                fields = {
                    "started": NOW - 600,
                    "expires_at": NOW + 6 * HOUR,
                    **kwargs,
                }
                p = rot.plan(
                    NOW,
                    self._cfg(),
                    self._accounts(),
                    [lease("L1", "acct0", "colab-a", **fields)],
                )
                self.assertEqual([c.role for c in self._creates(p)], [rot.ROLE_WARM])
                self.assertNotEqual(p.pool_state.get("top_up_blocked"), "stagger")

    def test_stagger_uses_newest_serving_lease_as_anchor(self):
        # 达标（3/3）：active 已老，但 pool 刚起 10min：新 warm 仍要与最新租约错开。
        p = rot.plan(
            NOW,
            self._cfg(),
            self._accounts(),
            [
                lease("L1", "acct0", "colab-a", started=NOW - 7200, expires_at=NOW + 6 * HOUR),
                lease(
                    "L2",
                    "acct1",
                    "colab-b",
                    role=rot.ROLE_POOL,
                    started=NOW - 600,
                    expires_at=NOW + 6 * HOUR,
                ),
                lease(
                    "L3",
                    "acct2",
                    "colab-c",
                    role=rot.ROLE_POOL,
                    started=NOW - 7200,
                    expires_at=NOW + 6 * HOUR,
                ),
            ],
        )
        self.assertEqual(self._creates(p), [])
        self.assertEqual(p.pool_state["top_up_blocked"], "stagger")
        self.assertAlmostEqual(p.pool_state["stagger_wait_s"], 1200.0)

    def test_stagger_released_below_min_serving(self):
        # 现网 2026-12-21 14:50：serviceable 2/4（缺口 2）、warm 错峰等待 438s
        # 仍挡补位 = 自我设限。低于 min_serving 必须先补缺口，错峰只在达标后生效。
        p = rot.plan(
            NOW,
            self._cfg(),
            self._accounts(8),  # N=8 → floor=4, cap=7
            [
                lease("L1", "acct0", "colab-a", started=NOW - 1362, expires_at=NOW + 6 * HOUR),
                lease(
                    "L2",
                    "acct1",
                    "colab-b",
                    role=rot.ROLE_POOL,
                    started=NOW - 1362,
                    expires_at=NOW + 6 * HOUR,
                ),
            ],
        )
        self.assertEqual(p.pool_state["serviceable"], 2)
        self.assertEqual(p.pool_state["min_serving"], 4)
        self.assertEqual(p.pool_state["gap"], 2)
        self.assertAlmostEqual(p.pool_state.get("stagger_wait_s"), 438.0)
        self.assertNotEqual(p.pool_state.get("top_up_blocked"), "stagger")
        self.assertEqual(p.pool_state.get("stagger_bypass"), "below_min_serving")
        self.assertEqual([c.role for c in self._creates(p)], [rot.ROLE_WARM])
        self.assertIn("错峰放行", p.reason)

    def test_stagger_still_applies_at_min_serving(self):
        # 4/4 达标：错峰照旧（相位优化）；只有低于下限才放行。
        p = rot.plan(
            NOW,
            self._cfg(),
            self._accounts(8),
            [
                lease("L1", "acct0", "colab-a", started=NOW - 1362, expires_at=NOW + 6 * HOUR),
                *[
                    lease(
                        f"L{i}",
                        f"acct{i - 1}",
                        f"colab-{chr(ord('a') + i - 1)}",
                        role=rot.ROLE_POOL,
                        started=NOW - 1362,
                        expires_at=NOW + 6 * HOUR,
                    )
                    for i in (2, 3, 4)
                ],
            ],
        )
        self.assertEqual(p.pool_state["serviceable"], 4)
        self.assertEqual(p.pool_state["min_serving"], 4)
        self.assertEqual(self._creates(p), [])
        self.assertEqual(p.pool_state["top_up_blocked"], "stagger")
        self.assertAlmostEqual(p.pool_state["stagger_wait_s"], 438.0)
        self.assertNotIn("stagger_bypass", p.pool_state)

    def test_stagger_keeps_offset_after_failover(self):
        # active 死亡、30min 前创建的 warm 接管：新 warm 与接管者已错开，
        # 不再额外等待。
        p = rot.plan(
            NOW,
            self._cfg(),
            self._accounts(),
            [
                lease(
                    "L1",
                    "acct0",
                    "colab-a",
                    status=rot.LOST,
                    finished=NOW - 10,
                    expires_at=NOW - 1,
                ),
                lease(
                    "L2",
                    "acct1",
                    "colab-b",
                    role=rot.ROLE_WARM,
                    started=NOW - 1800,
                    expires_at=NOW + 6 * HOUR,
                ),
            ],
        )
        self.assertTrue(any(isinstance(a, rot.Promote) for a in p.actions))
        creates = self._creates(p)
        self.assertEqual([c.role for c in creates], [rot.ROLE_WARM])
        self.assertNotIn(creates[0].account, {"acct0", "acct1"})


class ChurnP0Test(unittest.TestCase):
    """COLAB-CHURN-P0：短命退避（P0-1）、创建速率熔断（P0-1）、预算兜底（P0-2）。"""

    def test_short_lived_backoff_schedule(self):
        self.assertEqual(rot.short_lived_backoff(1), 120.0)
        self.assertEqual(rot.short_lived_backoff(2), 600.0)
        # 连续 3 次短命起必须至少休整 2 小时，防止继续换号试。
        self.assertGreaterEqual(rot.short_lived_backoff(3), 7200.0)
        self.assertEqual(rot.short_lived_backoff(4), 7200.0)
        self.assertGreaterEqual(rot.short_lived_backoff(9), 7200.0)

    def test_short_lived_threshold_covers_20_to_27_minute_deaths(self):
        """主导死亡模式（中位 22-26 分钟）必须算短命，旧 900s 阈值会漏判。"""
        self.assertEqual(rot.SHORT_LIVED_S, 1800.0)
        # 半开区间 [0, 1800)：1800s 起算活够，不再升级退避。
        for lifetime, expected in (
            (899.0, True),
            (900.0, True),
            (1260.0, True),
            (1799.0, True),
            (1800.0, False),
            (1801.0, False),
        ):
            with self.subTest(lifetime_s=lifetime):
                self.assertEqual(rot.is_short_lived(lifetime), expected)
        self.assertTrue(rot.is_short_lived(None), "寿命未知按短命处理，宁可多退避")

    def test_create_rate_limit_drops_warm_but_keeps_active_failover(self):
        # 已达全局上限：本轮 warm 补位被暂停并告警。
        p = rot.plan(
            NOW,
            cfg(max_creates_per_hour=8),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [lease("L1", "a", "colab-a", expires_at=NOW + 3600)],
            creates_last_hour=8,
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(creates, [])
        alerts = [a for a in p.actions if isinstance(a, rot.Alert)]
        self.assertIn("create_rate_limited", [a.kind for a in alerts])

        # active 接班是故障转移，必须放行。
        p = rot.plan(
            NOW,
            cfg(max_creates_per_hour=8),
            [acc("a", "colab-a"), acc("b", "colab-b")],
            [lease("L1", "a", "colab-a", status=rot.LOST, finished=NOW - 1)],
            creates_last_hour=100,
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual([c.role for c in creates], [rot.ROLE_ACTIVE])
        self.assertFalse(any(
            isinstance(a, rot.Alert) and a.kind == "create_rate_limited"
            for a in p.actions
        ), "只保留 active 接班时没有 warm/pool 动作被限流，不该告警")

    def test_create_rate_limit_allows_remaining_quota(self):
        p = rot.plan(
            NOW,
            cfg(max_creates_per_hour=8),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [lease("L1", "a", "colab-a", expires_at=NOW + 3600)],
            creates_last_hour=7,
        )
        creates = [a for a in p.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1, "used=7、cap=8 时还应放行 1 条")

    def test_rate_limited_pool_reason_never_claims_resident_warm(self):
        """问题清单 #21：warm 被限流丢掉后，reason 不得再写 “resident warm”。"""
        # 3 账号 → floor=2；active=1、warm=null，本轮 warm 补位被全局限流丢掉。
        p = rot.plan(
            NOW,
            cfg(max_creates_per_hour=8),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [lease("L1", "a", "colab-a", expires_at=NOW + 6 * HOUR)],
            creates_last_hour=8,
        )
        self.assertEqual([a for a in p.actions if isinstance(a, rot.CreateLease)], [])
        self.assertNotIn("resident warm", p.reason)
        self.assertIn("min_serving unmet 1/2", p.reason)
        self.assertIn("缺口 1", p.reason)
        self.assertIn("rate limited", p.reason)
        self.assertEqual(p.pool_state["top_up_blocked"], "rate_limited")
        self.assertFalse(p.pool_state["warm_present"])
        self.assertEqual(p.pool_state["gap"], 1)

    def test_no_account_shortfall_reason_states_gap_and_category(self):
        """serviceable<min_serving 且无可用账号：reason 必须明说缺口与原因类别。"""
        # active 只有 acct0；acct1/acct2 的 pool 刚死 → 本轮退避不可重选。
        p = rot.plan(
            NOW,
            cfg(),
            [acc("a", "colab-a"), acc("b", "colab-b"), acc("c", "colab-c")],
            [
                lease("L1", "a", "colab-a", expires_at=NOW + 6 * HOUR),
                lease(
                    "L2", "b", "colab-b", role=rot.ROLE_POOL, status=rot.LOST,
                    created=NOW - 500, started=NOW - 500, finished=NOW - 60,
                ),
                lease(
                    "L3", "c", "colab-c", role=rot.ROLE_POOL, status=rot.LOST,
                    created=NOW - 500, started=NOW - 500, finished=NOW - 60,
                ),
            ],
        )
        self.assertIn("min_serving unmet 1/2", p.reason)
        self.assertIn("未补位原因", p.reason)
        self.assertTrue(
            any(k in p.reason for k in ("no account", "backoff", "其他")),
            p.reason,
        )
        self.assertNotIn("resident warm", p.reason)
        self.assertIsNotNone(p.pool_state["top_up_blocked"])
        self.assertEqual(p.pool_state["gap"], 1)

    def test_warm_present_reason_has_no_absent_wording(self):
        """warm 真实存在时，reason 不再出现 “warm absent/未补位”。"""
        p = rot.plan(
            NOW,
            cfg(),
            [
                acc("a", "colab-a"), acc("b", "colab-b"),
                acc("c", "colab-c"), acc("d", "colab-d"),
            ],
            [
                lease("L1", "a", "colab-a", expires_at=NOW + 6 * HOUR),
                lease("L2", "b", "colab-b", role=rot.ROLE_WARM),
            ],
        )
        self.assertTrue(p.pool_state["warm_present"])
        self.assertEqual(p.pool_state["gap"], 0)
        self.assertNotIn("warm absent", p.reason)
        self.assertNotIn("未补位原因", p.reason)
        self.assertNotIn("resident warm", p.reason)

    def test_budget_exhausted_account_is_not_selected_for_pool_refill(self):
        active = lease("L1", "a", "colab-a", expires_at=NOW + 3600)
        dead = lease(
            "L2", "b", "colab-b", status=rot.LOST, role=rot.ROLE_POOL,
            created=NOW - 500, started=NOW - 500, finished=NOW - 60,
        )
        exhausted = acc(
            "c", "colab-c",
            usage=rot.Usage(starts_24h=8),
            budget=rot.Budget(max_starts_24h=8, max_hours_24h=8.0, max_hours_7d=40.0),
        )
        p = rot.plan(
            NOW,
            cfg(pool=rot.PoolConfig(enabled=True, min_serving=1)),
            [acc("a", "colab-a"), acc("b", "colab-b"), exhausted],
            [active, dead],
        )
        self.assertFalse(
            any(isinstance(a, rot.CreateLease) for a in p.actions),
            "预算耗尽的账号不能拿来做 pool 补位",
        )
        self.assertTrue(any(
            isinstance(a, rot.Alert) and a.kind == "pool_replace_no_account"
            for a in p.actions
        ))
        row = next(r for r in p.candidates if r["slug"] == "c")
        self.assertFalse(row["ok"])
        self.assertIn("预算", row["reason"])

    def test_budget_exhausted_hours_blocks_pool_refill(self):
        for usage in (rot.Usage(hours_24h=8.0), rot.Usage(hours_7d=40.0)):
            exhausted = acc("c", "colab-c", usage=usage)
            self.assertIsNotNone(
                rot.budget_exhausted_reason(usage, exhausted.budget, cfg()),
                f"hours 预算打顶必须拦住：{usage}",
            )


class DrainExemptWiringTest(unittest.TestCase):
    """Colab 排空豁免接线：空标记等价 / 标记命中生效且历史字段不误启。

    判定只认 marker（经 sentinel.load_marker() 载入），租约记录上的历史
    sentinel/skip_drain 字段不参与排空豁免判定。
    """

    def _use_marker(self, doc):
        import json
        import os
        import tempfile

        path = Path(tempfile.mkdtemp()) / "sentinel.json"
        path.write_text(json.dumps(doc))
        old = os.environ.get("COLAB_LAB_SENTINEL_STATE")
        os.environ["COLAB_LAB_SENTINEL_STATE"] = str(path)
        self.addCleanup(self._restore_env, old)
        return path

    @staticmethod
    def _restore_env(old):
        import os

        if old is None:
            os.environ.pop("COLAB_LAB_SENTINEL_STATE", None)
        else:
            os.environ["COLAB_LAB_SENTINEL_STATE"] = old

    def _scenario(self, **lease_kw):
        # active=Colab 哨兵账号临期（expires_at <= lead_s = 900s），
        # 另一账号上有 READY warm：这是交接的标准触发点。
        return (
            cfg(),
            [acc("cozzy1147", "colab-a"), acc("cozzy1180", "colab-b")],
            [
                lease("L1", "cozzy1147", "colab-a", expires_at=NOW + 60, **lease_kw),
                lease("L2", "cozzy1180", "colab-b", role=rot.ROLE_WARM),
            ],
        )

    def test_empty_marker_matches_missing_marker_baseline(self):
        """空标记与现状逐字等价：动作序列与“无 marker”基线完全一致。"""
        # 无 marker（默认环境）：临期 active + READY warm 照常 MarkDraining。
        c0, a0, l0 = self._scenario()
        baseline = rot.plan(NOW, c0, a0, l0)
        self.assertTrue(
            any(isinstance(a, rot.MarkDraining) for a in baseline.actions),
            "基线：临期 active 应有 MarkDraining",
        )

        # 显式空标记 {"leases": {}}：与无 marker 逐字等价。
        self._use_marker({"leases": {}})
        c1, a1, l1 = self._scenario()
        empty = rot.plan(NOW, c1, a1, l1)
        self.assertEqual(
            [type(a).__name__ for a in empty.actions],
            [type(a).__name__ for a in baseline.actions],
            "空标记动作序列必须与无 marker 基线一致",
        )
        self.assertEqual(empty.reason, baseline.reason)
        self.assertTrue(any(isinstance(a, rot.MarkDraining) for a in empty.actions))

    def test_marker_hit_exempts_drain_and_historical_field_does_not(self):
        """标记命中 → 豁免生效；仅有历史字段而 marker 缺失 → 不误启。"""
        # 1) 标记命中 active（provider=colab）→ 不再 MarkDraining。
        self._use_marker({"leases": {"L1": {"provider": "colab", "slot": 2}}})
        c1, a1, l1 = self._scenario()
        hit = rot.plan(NOW, c1, a1, l1)
        self.assertFalse(
            any(isinstance(a, rot.MarkDraining) for a in hit.actions),
            "marker 命中的 Colab 哨兵账号不得被 MarkDraining",
        )
        self.assertIn("drain-exempt", hit.reason)

        # 2) 仅有历史 sentinel/skip_drain 字段、marker 缺失 → 不重新启用豁免。
        self._use_marker({"leases": {}})
        c2, a2, l2 = self._scenario(sentinel=True, skip_drain=True)
        hist = rot.plan(NOW, c2, a2, l2)
        self.assertTrue(
            any(isinstance(a, rot.MarkDraining) for a in hist.actions),
            "历史 sentinel/skip_drain 字段不得在 marker 缺失时重新启用排空豁免",
        )


if __name__ == "__main__":
    unittest.main()
