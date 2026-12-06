#!/usr/bin/env python3
"""RotationController + LeaseManager per-lease 改造的离线测试。

全部用假租约/假 runtime/真 asyncio 代理，不碰网络、不开真实 Colab 租约。
"""

from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import colab_proxy as cp  # noqa: E402
import executor_lease as el  # noqa: E402
import logging_setup  # noqa: E402
import rotation as rot  # noqa: E402
import rotation_controller as rc  # noqa: E402
import scheduler as sch  # noqa: E402

NOW = 1_000_000.0
TOKEN = "tok-test"
RELAY_TOKEN = "relay-token-0123456789abcdef"
OK_STDOUT = (
    "__BRIDGE_PID__ 4242\n"
    "__BRIDGE_NODE__ 22.23.4\n"
    "__BRIDGE_PI__ 1.5.2\n"
    "__BRIDGE_BOOTSTRAP__ ok\n"
)
PROBE_ALIVE = 'probe\n__BRIDGE_PROBE__ {"alive": true}\n'


def generous_budget() -> dict:
    return {"max_hours_24h": 8, "max_hours_7d": 40, "max_starts_24h": 10}


def write_config(path: Path, *, enabled: bool = True, **overrides) -> None:
    # 这些用例测轮转/代理接线，不测常驻容量下限；显式 floor=1 保持原语义
    # （pool 段的覆盖是合并而不是整体替换）。
    pool = {"min_serving": 1}
    pool.update(overrides.pop("pool", None) or {})
    doc = {
        "enabled": enabled,
        "lead_s": 3600,
        "window_s": 21600,
        "drain_timeout_s": 300,
        "pool": pool,
        "accounts": {
            "primary": {"backend": "colab-a", "port": 19002, "budget": generous_budget()},
            "cozzy1141": {"backend": "colab-b", "port": 19003, "budget": generous_budget()},
        },
    }
    doc.update(overrides)
    path.write_text(json.dumps(doc))


def account_dicts(*slugs: str) -> list[dict]:
    return [
        {
            "slug": slug,
            "enabled": True,
            "cooldown_until": 0.0,
            "consecutive_failures": 0,
            "last_used": None,
        }
        for slug in slugs
    ]


def lease_row(
    lid: str,
    account: str,
    name: str,
    *,
    status: str = rot.ACTIVE,
    role: str = rot.ROLE_ACTIVE,
    created: float = NOW - 10000,
    expires_at: float | None = None,
    **kw,
) -> dict:
    row = {
        "id": lid,
        "account": account,
        "name": name,
        "status": status,
        "role": role,
        "created": created,
        "started": created,
        "expires_at": NOW + 20000 if expires_at is None else expires_at,
        "draining": False,
        "draining_since": None,
        "finished": None,
        "unassigned": False,
    }
    row.update(kw)
    return row


class FakeLeaseManager:
    """只记调用、不碰远端的 LeaseManager 替身。"""

    def __init__(self, rows: list[dict] | None = None) -> None:
        self.rows = [dict(r) for r in (rows or [])]
        self.calls: list[tuple] = []
        self.rotation_managed = False
        self.list_error: Exception | None = None

    def list(self) -> list[dict]:
        if self.list_error is not None:
            raise self.list_error
        return [dict(r) for r in self.rows]

    def _find(self, lease_id: str) -> dict:
        for row in self.rows:
            if row["id"] == lease_id:
                return row
        raise KeyError(lease_id)

    def create(
        self, account: str, *, name: str | None = None, role: str = "active", ttl_s=None
    ) -> dict:
        rec = lease_row(
            f"new-{len(self.rows)}",
            account,
            name or "colab-a",
            role=role,
            created=NOW,
            expires_at=NOW + (ttl_s or 0),
        )
        self.rows.append(rec)
        self.calls.append(("create", account, name, role, ttl_s))
        return dict(rec)

    def stop(self, lease_id: str, *, force_unassign=False, reason="rotation", **kw) -> dict:
        row = self._find(lease_id)
        row["status"] = "stopped"
        row["finished"] = NOW
        self.calls.append(("stop", lease_id, force_unassign, reason))
        return dict(row)

    def mark_draining(self, lease_id: str) -> dict:
        row = self._find(lease_id)
        row["draining"] = True
        row["draining_since"] = NOW
        self.calls.append(("mark_draining", lease_id))
        return dict(row)

    def clear_draining(self, lease_id: str) -> dict:
        row = self._find(lease_id)
        row["draining"] = False
        row["draining_since"] = None
        self.calls.append(("clear_draining", lease_id))
        return dict(row)

    def promote(self, lease_id: str) -> dict:
        row = self._find(lease_id)
        row["role"] = "active"
        row["draining"] = False
        row["draining_since"] = None
        self.calls.append(("promote", lease_id))
        return dict(row)

    def release_runtime(self, lease_id: str) -> dict:
        row = self._find(lease_id)
        row["unassigned"] = True
        self.calls.append(("release_runtime", lease_id))
        return dict(row)

    def find_by_name(self, name: str) -> dict | None:
        for row in self.rows:
            if row["name"] == name and row["status"] in ("starting", "active", "stopping"):
                return dict(row)
        return None


class ControllerTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.config_path = self.dir / "rotation.json"
        self.state_path = self.dir / "state" / "rotation.json"
        self.control_path = self.dir / "state" / "colab-proxy.json"
        self.status_path = self.dir / "state" / "colab-proxy-status.json"
        write_config(self.config_path)

    def tearDown(self):
        logging_setup.reset("rotation")
        self._tmp.cleanup()

    def _controller(self, mgr, **kw):
        kw.setdefault("accounts_provider", lambda: account_dicts("primary", "cozzy1141"))
        return rc.RotationController(
            mgr,
            config_path=self.config_path,
            state_path=self.state_path,
            proxy_control_path=self.control_path,
            proxy_status_path=self.status_path,
            now=lambda: NOW,
            **kw,
        )

    def _state(self) -> dict:
        return json.loads(self.state_path.read_text())

    def _control(self) -> dict | None:
        try:
            return json.loads(self.control_path.read_text())
        except (OSError, json.JSONDecodeError):
            return None

    def test_disabled_is_dry_run(self):
        write_config(self.config_path, enabled=False)
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a", expires_at=NOW + 100)])
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertTrue(any(isinstance(a, rot.CreateLease) for a in plan.actions))
        self.assertEqual(mgr.calls, [])
        self.assertIsNone(self._control())
        self.assertFalse(mgr.rotation_managed)
        state = self._state()
        self.assertFalse(state["enabled"])
        self.assertFalse(state["executed"])
        self.assertEqual(state["active"]["id"], "L1")

    def test_healthy_no_action(self):
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.actions, [])
        self.assertEqual(mgr.calls, [])
        self.assertTrue(mgr.rotation_managed)

    def test_lead_creates_warm_on_second_account(self):
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a", expires_at=NOW + 3500)])
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(len(plan.actions), 1)
        self.assertIsInstance(plan.actions[0], rot.CreateLease)
        self.assertEqual(mgr.calls, [("create", "cozzy1141", "colab-b", "warm", 21600.0)])
        # warm 没就绪时代理目标仍指 active（colab-a）：控制器在首轮
        # tick 确立目标，后续 tick 不再重复写（generation 不变）。
        control = self._control()
        self.assertEqual(control["target"], "colab-a")
        self.assertEqual(control["generation"], 1)
        state = self._state()
        self.assertEqual(state["warm"]["backend"], "colab-b")
        self.assertEqual(state["warm"]["account"], "cozzy1141")

    def test_legacy_active_name_resolves_to_mapped_proxy_target(self):
        # 旧租约名是 legacy 的 "colab"：代理目标应按账号映射到 colab-a，
        # 而不是每 tick 报 proxy_unknown_target。
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab")])
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.actions, [])
        control = self._control()
        self.assertEqual(control["target"], "colab-a")
        self.assertEqual(control["generation"], 1)
        self.assertEqual(self._state()["alerts"], [])

    def test_legacy_active_lead_creates_warm_on_cozzy1141(self):
        # 旧租约临期时，第一个 warm 仍落在 cozzy1141（colab-b）。
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab", expires_at=NOW + 3500)])
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(len(plan.actions), 1)
        self.assertIsInstance(plan.actions[0], rot.CreateLease)
        self.assertEqual(mgr.calls, [("create", "cozzy1141", "colab-b", "warm", 21600.0)])
        control = self._control()
        self.assertEqual(control["target"], "colab-a")

    def test_warm_ready_marks_draining_and_switches_proxy(self):
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 3500),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual([type(a).__name__ for a in plan.actions], ["MarkDraining"])
        self.assertIn(("mark_draining", "L1"), mgr.calls)
        control = self._control()
        self.assertEqual(control["target"], "colab-b")
        self.assertEqual(control["generation"], 1)
        state = self._state()
        self.assertEqual(state["proxy"]["target"], "colab-b")
        self.assertTrue(state["active"]["draining"])

    def test_drain_overdue_without_sessions_keeps_draining(self):
        # P0-2 改名/改断言：drain_timeout_s 不再触发 Stop。无 provider
        # （会话数读不到，active_sessions=None）且未到硬上限时，超期只发
        # draining_overdue 告警，不 Promote、不 Stop。旧名
        # test_drain_timeout_promotes_and_stops_old。
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 301,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "draining")
        self.assertEqual([type(a).__name__ for a in plan.actions], ["Alert"])
        alert = plan.actions[0]
        self.assertEqual(alert.kind, "draining_overdue")
        self.assertEqual(
            alert.message, "draining 超时未排空 lease=L1 backend=colab-a sessions=None"
        )
        self.assertNotIn(("promote", "L2"), mgr.calls)
        self.assertNotIn(("stop", "L1", False, "rotation"), mgr.calls)
        self.assertEqual(mgr._find("L1")["status"], "active")
        state = self._state()
        self.assertTrue(any(a.get("kind") == "draining_overdue" for a in state["alerts"]))

    def test_actions_are_logged_to_rotation_jsonl_and_action_history(self):
        # R1：执行的 Promote/StopLease 必须进 logs/rotation.jsonl，并且
        # rotation.json 的 action_history 里留一条带时间戳的记录
        # （last_plan 每 tick 被覆盖，不能作为唯一的动作记录）。
        # P0-2：交接触发条件由 drain_timeout 改为硬上限，本用例把 draining
        # 时长改到 3601 秒（过 drain_max_s），其余断言不变。
        logging_setup.configure("rotation", log_dir=self.dir / "logs", console=False)
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 3601,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr)
        ctl.tick(NOW)

        log_path = self.dir / "logs" / "rotation.jsonl"
        self.assertTrue(log_path.is_file(), "控制器日志必须落到 logs/rotation.jsonl")
        rows = logging_setup.read_entries(log_path)
        actions = [r for r in rows if r.get("event") == "rotation_action"]
        self.assertEqual([r["action"] for r in actions], ["Promote", "StopLease", "ClearDraining"])
        promote = actions[0]
        self.assertIn("rotation action=Promote", promote["msg"])
        self.assertEqual(promote["lease_id"], "L2")
        self.assertEqual(promote["backend"], "colab-b")
        self.assertEqual(promote["role"], "active")
        self.assertEqual(promote["status_before"], "active")
        self.assertEqual(promote["status_after"], "active")
        stop = actions[1]
        self.assertEqual(stop["lease_id"], "L1")
        self.assertEqual(stop["backend"], "colab-a")
        self.assertEqual(stop["status_before"], "active")
        self.assertEqual(stop["status_after"], "stopped")

        history = self._state()["action_history"]
        self.assertEqual([h["action"] for h in history], ["Promote", "StopLease", "ClearDraining"])
        self.assertEqual(history[1]["lease_id"], "L1")
        self.assertEqual(history[1]["at"], NOW)
        self.assertEqual(history[1]["status_before"], "active")

    def test_duplicate_active_cleanup_is_warned(self):
        # 两个 role=active 的 holding 租约：plan 按最新 created 挑 active，
        # 停另一个。控制器必须留一条 WARNING，带上两个租约的 id/created/status
        # （2026-11-25 事故就是这条路径杀了健康的 warm）。
        logging_setup.configure("rotation", log_dir=self.dir / "logs", console=False)
        mgr = FakeLeaseManager(
            [
                lease_row("L_old", "primary", "colab-a", created=NOW - 5000),
                lease_row("L_new", "cozzy1141", "colab-b", created=NOW - 100),
            ]
        )
        ctl = self._controller(mgr)
        ctl.tick(NOW)
        self.assertIn(("stop", "L_old", False, "rotation"), mgr.calls)
        rows = logging_setup.read_entries(self.dir / "logs" / "rotation.jsonl", level="WARNING")
        warnings = [r for r in rows if "duplicate active cleanup" in r["msg"]]
        self.assertEqual(len(warnings), 1)
        self.assertIn("L_old", warnings[0]["msg"])
        self.assertIn("L_new", warnings[0]["msg"])
        self.assertEqual([h["action"] for h in self._state()["action_history"]], ["StopLease"])

    def test_proxy_zero_connections_ends_drain_early(self):
        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        self.status_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "target": "colab-a",
                    "generation": 1,
                    "connections": {"colab-a": 0, "colab-b": 1},
                    "updated": NOW,
                }
            )
        )
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 10,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "handoff complete")
        self.assertIn(("promote", "L2"), mgr.calls)

    def test_real_sessions_block_early_handoff_even_if_proxy_zero(self):
        # 核心回归：代理连接数已归零（keep-alive 残留也可能 0），但真实会话
        # 仍 > 0 时绝不能提前交接——否则旧 runtime 上的会话被断。
        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        self.status_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "target": "colab-a",
                    "generation": 1,
                    "connections": {"colab-a": 0, "colab-b": 1},
                    "updated": NOW,
                }
            )
        )
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 10,  # 远未到 drain_timeout
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr, session_count_provider=lambda backend, account: 2)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "draining")
        self.assertNotIn(("stop", "L1", False, "rotation"), mgr.calls)

    def test_legacy_lease_name_resolves_sessions_via_account(self):
        # P0-1：旧租约名 colab 不在 relay 表里，控制器把 account 一并传给
        # 提供方，由提供方按 primary → colab-a 解析；会话数 2 时 draining
        # 中不 Stop（与 P0-2 联合验证的部分只做到“不 Stop”）。
        seen: list[tuple[str, str]] = []

        def provider(backend: str, account: str = "") -> int:
            seen.append((backend, account))
            return 2

        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 10,  # 远未到 drain_timeout
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr, session_count_provider=provider)
        plan = ctl.tick(NOW)
        self.assertEqual(seen, [("colab", "primary")])
        self.assertEqual(plan.reason, "draining")
        self.assertNotIn(("stop", "L1", False, "rotation"), mgr.calls)

    def test_real_sessions_zero_ends_drain_even_if_proxy_busy(self):
        # 反向：代理还挂着残留连接（keep-alive > 0），但真实会话已为 0，
        # 应视为已排空、提前交接。
        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        self.status_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "target": "colab-a",
                    "generation": 1,
                    "connections": {"colab-a": 3, "colab-b": 1},
                    "updated": NOW,
                }
            )
        )
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 10,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr, session_count_provider=lambda backend, account: 0)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "handoff complete")
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)

    def test_session_provider_failure_falls_back_to_time(self):
        # 提供方失败（返回 None）必须退回硬上限口径（P0-2：drain_timeout 不再
        # 触发交接）：未到硬上限时不交接，也绝不能因为异常把 tick 搞崩。
        def boom(backend, account=""):
            raise RuntimeError("health endpoint down")

        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 10,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr, session_count_provider=boom)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "draining")
        self.assertNotIn(("stop", "L1", False, "rotation"), mgr.calls)

    def test_session_provider_none_hands_off_only_at_hard_cap(self):
        # P0-2 改写：提供方持续读不到（None）时，drain_timeout 不再触发交接；
        # 只有到硬上限才交接：自 draining 起 drain_max_s（3600 秒），或租约
        # 剩余寿命低于 drain_min_remaining_s（600 秒）。旧名
        # test_session_provider_none_falls_back_to_time_then_timeout_hands_off。
        def _run(draining_since, expires_at):
            mgr = FakeLeaseManager(
                [
                    lease_row(
                        "L1",
                        "primary",
                        "colab-a",
                        expires_at=expires_at,
                        draining=True,
                        draining_since=draining_since,
                    ),
                    lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
                ]
            )
            ctl = self._controller(
                mgr, session_count_provider=lambda backend, account: None
            )
            return ctl.tick(NOW), mgr

        # 301 秒：过 drain_timeout（300）但未到任何硬上限 → 继续 draining。
        plan, mgr = _run(NOW - 301, NOW + 3500)
        self.assertEqual(plan.reason, "draining")
        self.assertNotIn(("stop", "L1", False, "rotation"), mgr.calls)
        self.assertTrue(
            any(
                isinstance(a, rot.Alert) and a.kind == "draining_overdue"
                for a in plan.actions
            )
        )
        # 3601 秒：过 drain_max_s（3600）→ 交接。
        plan, mgr = _run(NOW - 3601, NOW + 3500)
        self.assertEqual(plan.reason, "handoff complete")
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)
        # 租约只剩 500 秒：低于 drain_min_remaining_s（600）→ 交接。
        plan, mgr = _run(NOW - 10, NOW + 500)
        self.assertEqual(plan.reason, "handoff complete")
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)

    def test_pre_stop_rescue_runs_before_stop_with_backend(self):
        # P0-2：draining 3601 秒（过 drain_max_s）才触发 Stop，抢救随之运行。
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 3601,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        seen: list[tuple[str, str, str]] = []
        ctl = self._controller(
            mgr,
            pre_stop_rescue=lambda lid, backend, account: seen.append((lid, backend, account)),
        )
        ctl.tick(NOW)
        self.assertEqual(seen, [("L1", "colab-a", "primary")])
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)

    # P0-2：新语义下须过硬上限才交接——draining 3601 秒（过 drain_max_s 3600 秒），抢救随之运行。
    def _handoff_mgr(self):
        return FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 3601,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )

    def test_rescue_outcome_recorded_in_state(self):
        # P0-2：新语义下须过硬上限才交接（_handoff_mgr：draining 3601 秒，过 drain_max_s）。
        summary = {
            "ok": ["repo-a"],
            "failed": [],
            "skipped": [],
            "dest": "/state/rescue/L1/20261128T000000Z",
            "cwd_source": "session-ps",
            "pi_sessions_ok": True,
            "pi_sessions_files": 3,
            "pi_sessions_bytes": 1234,
        }
        mgr = self._handoff_mgr()
        ctl = self._controller(
            mgr, pre_stop_rescue=lambda lid, backend, account: summary
        )
        ctl.tick(NOW)
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)
        entry = self._state()["rescue_outcomes"]["L1"]
        self.assertEqual(entry["outcome"], "ok")
        self.assertEqual(entry["trigger"], "stop")
        self.assertEqual(entry["at"], NOW)
        self.assertEqual(entry["dest"], "/state/rescue/L1/20261128T000000Z")
        self.assertIsNone(entry["reason"])
        self.assertEqual(entry["pi_sessions_files"], 3)
        self.assertEqual(entry["pi_sessions_bytes"], 1234)
        self.assertEqual(entry["workspaces_ok"], ["repo-a"])
        self.assertEqual(entry["workspaces_failed"], [])
        self.assertEqual(entry["cwd_source"], "session-ps")

    def test_rescue_partial_outcome(self):
        # P0-2：新语义下须过硬上限才交接（_handoff_mgr：draining 3601 秒，过 drain_max_s）。
        summary = {
            "ok": ["repo-a"],
            "failed": ["repo-b"],
            "skipped": [],
            "dest": "/state/rescue/L1/20261128T000000Z",
            "cwd_source": "fallback-repos",
            "pi_sessions_ok": True,
            "pi_sessions_files": 2,
            "pi_sessions_bytes": 100,
        }
        mgr = self._handoff_mgr()
        ctl = self._controller(
            mgr, pre_stop_rescue=lambda lid, backend, account: summary
        )
        ctl.tick(NOW)
        entry = self._state()["rescue_outcomes"]["L1"]
        self.assertEqual(entry["outcome"], "partial")
        self.assertEqual(entry["workspaces_ok"], ["repo-a"])
        self.assertEqual(entry["workspaces_failed"], ["repo-b"])

    def test_rescue_failed_outcome_when_nothing_ok(self):
        # P0-2：新语义下须过硬上限才交接（_handoff_mgr：draining 3601 秒，过 drain_max_s）。
        summary = {
            "ok": [],
            "failed": ["repo-a"],
            "skipped": [],
            "dest": "/state/rescue/L1/20261128T000000Z",
            "cwd_source": "session-ps",
            "pi_sessions_ok": False,
            "pi_sessions_files": 0,
            "pi_sessions_bytes": 0,
        }
        mgr = self._handoff_mgr()
        ctl = self._controller(
            mgr, pre_stop_rescue=lambda lid, backend, account: summary
        )
        ctl.tick(NOW)
        self.assertEqual(self._state()["rescue_outcomes"]["L1"]["outcome"], "failed")

    def test_rescue_none_records_skipped(self):
        # P0-2：新语义下须过硬上限才交接（_handoff_mgr：draining 3601 秒，过 drain_max_s）。
        mgr = self._handoff_mgr()
        ctl = self._controller(
            mgr, pre_stop_rescue=lambda lid, backend, account: None
        )
        ctl.tick(NOW)
        entry = self._state()["rescue_outcomes"]["L1"]
        self.assertEqual(entry["outcome"], "skipped")
        self.assertEqual(entry["reason"], "rescue returned None")
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)

    def test_rescue_exception_records_failed_and_still_stops(self):
        # P0-2：新语义下须过硬上限才交接（_handoff_mgr：draining 3601 秒，过 drain_max_s）。
        def boom(lease_id, backend, account=""):
            raise RuntimeError("sync pull exploded")

        mgr = self._handoff_mgr()
        ctl = self._controller(mgr, pre_stop_rescue=boom)
        ctl.tick(NOW)
        entry = self._state()["rescue_outcomes"]["L1"]
        self.assertEqual(entry["outcome"], "failed")
        self.assertEqual(entry["reason"], "RuntimeError")
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)
        self.assertTrue(any(a["kind"] == "rescue_failed" for a in self._state()["alerts"]))

    def test_rescue_failure_does_not_block_stop(self):
        # 硬要求：抢救抛异常时 Stop 仍必须执行，且留一条告警。
        # P0-2：draining 3601 秒（过 drain_max_s）才触发 Stop。
        def boom(lease_id, backend, account=""):
            raise RuntimeError("sync pull exploded")

        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 3601,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = self._controller(mgr, pre_stop_rescue=boom)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "handoff complete")
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)
        self.assertEqual(mgr._find("L1")["status"], "stopped")
        self.assertTrue(any(a["kind"] == "rescue_failed" for a in self._state()["alerts"]))

    def test_warm_failed_clears_draining_and_proxy_back(self):
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 3500,
                    draining=True,
                    draining_since=NOW - 10,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM, status=rot.FAILED),
            ]
        )
        ctl = self._controller(mgr)
        ctl.tick(NOW)
        self.assertIn(("clear_draining", "L1"), mgr.calls)
        self.assertFalse(mgr._find("L1")["draining"])
        self.assertEqual(self._control()["target"], "colab-a")
        self.assertTrue(any(a["kind"] == "successor_failed" for a in self._state()["alerts"]))

    def test_no_successor_account_alerts_but_keeps_active(self):
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a", expires_at=NOW + 100)])
        ctl = self._controller(mgr, accounts_provider=lambda: account_dicts("primary"))
        plan = ctl.tick(NOW)
        self.assertTrue(any(isinstance(a, rot.Alert) for a in plan.actions))
        self.assertEqual(mgr.calls, [])
        self.assertTrue(any(a["kind"] == "no_successor" for a in self._state()["alerts"]))

    def test_fallback_rescue_runs_once_and_survives_restart(self):
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a", expires_at=NOW + 100)])
        seen: list[tuple[str, str, str]] = []
        rescue = lambda lid, backend, account: seen.append((lid, backend, account))
        ctl = self._controller(
            mgr,
            accounts_provider=lambda: account_dicts("primary"),
            pre_stop_rescue=rescue,
        )
        first = ctl.tick(NOW)
        self.assertTrue(any(isinstance(a, rot.FallbackRescue) for a in first.actions))
        self.assertEqual(seen, [("L1", "colab-a", "primary")])
        self.assertEqual(mgr.calls, [], "兜底抢救不能动租约/停租约")
        state = self._state()
        self.assertEqual(state["rescued_leases"], ["L1"])
        self.assertIn("FallbackRescue", state["last_plan"]["actions"])

        second = ctl.tick(NOW + 30)
        self.assertFalse(any(isinstance(a, rot.FallbackRescue) for a in second.actions))
        self.assertEqual(seen, [("L1", "colab-a", "primary")], "同一租约不能每 30s 重复抢救")

        # 进程重启后从 rotation.json 状态文件恢复去重集合。
        restarted = self._controller(
            mgr,
            accounts_provider=lambda: account_dicts("primary"),
            pre_stop_rescue=rescue,
        )
        third = restarted.tick(NOW + 60)
        self.assertFalse(any(isinstance(a, rot.FallbackRescue) for a in third.actions))
        self.assertEqual(seen, [("L1", "colab-a", "primary")])

    def test_fallback_rescue_failure_only_alerts_and_keeps_active(self):
        def boom(lease_id, backend, account=""):
            raise RuntimeError("sync pull exploded")

        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a", expires_at=NOW + 100)])
        ctl = self._controller(
            mgr, accounts_provider=lambda: account_dicts("primary"), pre_stop_rescue=boom
        )
        first = ctl.tick(NOW)
        self.assertEqual(first.reason, "no successor account")
        self.assertEqual(mgr.calls, [])
        self.assertEqual(mgr._find("L1")["status"], "active")
        failed = [a for a in self._state()["alerts"] if a["kind"] == "rescue_failed"]
        self.assertEqual(len(failed), 1)
        self.assertIn("L1", failed[0]["message"])

        # 失败也只抢救一次，并且下一轮 tick 不抛异常。
        second = ctl.tick(NOW + 30)
        self.assertFalse(any(isinstance(a, rot.FallbackRescue) for a in second.actions))
        self.assertEqual(
            len([a for a in self._state()["alerts"] if a["kind"] == "rescue_failed"]), 1
        )

    def test_fallback_rescue_skips_later_pre_stop_rescue_for_same_lease(self):
        # 兜底已经拉过 L1：之后 warm 就绪走正常 handoff 时不再重复拉。
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state_path.write_text(json.dumps({"rescued_leases": ["L1"]}))
        mgr = FakeLeaseManager(
            [
                lease_row(
                    "L1",
                    "primary",
                    "colab-a",
                    expires_at=NOW + 100,
                    draining=True,
                    draining_since=NOW - 400,
                ),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        seen: list[tuple[str, str]] = []
        ctl = self._controller(
            mgr, pre_stop_rescue=lambda lid, b, account="": seen.append((lid, b))
        )
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "handoff complete")
        self.assertIn(("stop", "L1", False, "rotation"), mgr.calls)
        self.assertEqual(seen, [])

    def test_list_failure_skips_execution(self):
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        mgr.list_error = RuntimeError("state 读失败")
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.reason, "lease_list_failed")
        self.assertEqual(plan.actions, [])
        self.assertEqual(mgr.calls, [])
        self.assertTrue(any(a["kind"] == "lease_list_failed" for a in self._state()["alerts"]))

    def test_usage_ledger_settles_finished_lease(self):
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a"),
                lease_row(
                    "L0",
                    "primary",
                    "colab-a",
                    status="stopped",
                    role="",
                    created=NOW - 7200,
                    expires_at=NOW - 3600,
                    finished=NOW - 3600,
                ),
            ]
        )
        ctl = self._controller(mgr)
        ctl.tick(NOW)
        state = self._state()
        self.assertIn("L0", state["settled_leases"])
        self.assertAlmostEqual(state["usage"]["primary"]["hours_24h"], 1.0)
        # 新控制器实例能从状态文件恢复已结算集合，不重复记账。
        ctl2 = self._controller(mgr)
        self.assertIn("L0", ctl2._settled)
        ctl2.tick(NOW)
        self.assertAlmostEqual(self._state()["usage"]["primary"]["hours_24h"], 1.0)

    def test_rotation_managed_flag_follows_enabled(self):
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        ctl = self._controller(mgr)
        ctl.tick(NOW)
        self.assertTrue(mgr.rotation_managed)
        write_config(self.config_path, enabled=False)
        ctl.tick(NOW)
        self.assertFalse(mgr.rotation_managed)

    def test_config_defaults_and_warnings(self):
        missing = self.dir / "no-such.json"
        cfg, accounts, warnings = rc.load_rotation_config(missing)
        self.assertFalse(cfg.enabled)
        self.assertEqual(cfg.lead_s, 3600.0)
        self.assertEqual(cfg.drain_timeout_s, 300.0)
        self.assertEqual(cfg.drain_max_s, 3600.0)
        self.assertEqual(cfg.drain_min_remaining_s, 600.0)
        self.assertEqual(accounts["primary"].backend, "colab-a")
        self.assertEqual(accounts["cozzy1141"].port, 19003)
        self.assertTrue(warnings)
        bad = self.dir / "bad.json"
        bad.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "lead_s": "soon",
                    "drain_timeout_s": -5,
                    "drain_max_s": "x",
                    "drain_min_remaining_s": -10,
                    "accounts": {
                        "cozzy1141": {"backend": "colab-a", "port": 19003},
                        "cozzy1147": {"backend": "colab-c", "port": "x"},
                    },
                }
            )
        )
        cfg, accounts, warnings = rc.load_rotation_config(bad)
        self.assertTrue(cfg.enabled)
        self.assertEqual(cfg.lead_s, 3600.0)
        self.assertEqual(cfg.drain_timeout_s, 300.0)
        self.assertEqual(cfg.drain_max_s, 3600.0)
        self.assertEqual(cfg.drain_min_remaining_s, 600.0)
        # colab-a 已被 primary 占：cozzy1141 的重复映射被忽略。
        self.assertEqual(accounts["cozzy1141"].backend, "colab-b")
        self.assertEqual(accounts["cozzy1147"].backend, "colab-c")
        self.assertTrue(len(warnings) >= 3)

    def test_config_parses_nested_budget_and_grants_configured_ttl(self):
        # rotation.json 的预算嵌在 accounts.<slug>.budget 子键下。旧实现把
        # 整个账号 dict 传给 _as_budget，顶层找不到 max_hours_*，静默回落
        # Budget(4/20/3)，新租约 TTL 被砍到 4h。这里用线上同款结构断言
        # 预算解析正确，且 _granted_window 给出配置的 11h TTL（39600s）。
        # 不读线上真实 rotation.json：全部用临时文件构造。
        path = self.dir / "nested-budget.json"
        path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "lead_s": 3600,
                    "window_s": 39600,  # 11h
                    "accounts": {
                        "primary": {
                            "backend": "colab-a",
                            "port": 19002,
                            "budget": {
                                "max_hours_24h": 24,
                                "max_hours_7d": 168,
                                "max_starts_24h": 8,
                            },
                        },
                    },
                }
            )
        )
        cfg, accounts, warnings = rc.load_rotation_config(path)
        self.assertEqual(warnings, [])
        self.assertEqual(accounts["primary"].budget, rot.Budget(24.0, 168.0, 8))
        view = rot.AccountView(
            slug="primary", backend="colab-a", budget=accounts["primary"].budget
        )
        grant = rot._granted_window(view, cfg)
        self.assertIsNotNone(grant)
        self.assertEqual(grant[0], 39600.0)  # lease TTL = 11h
        self.assertEqual(grant[1], 36000.0)  # 可服务 10h（扣掉 1h lead）

    def test_legacy_account_without_budget_subkey_keeps_defaults(self):
        # 没有 budget 子键的旧账号回落默认预算模板（24h/168h/8 次启动）。
        path = self.dir / "legacy-no-budget.json"
        path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "accounts": {
                        "primary": {"backend": "colab-a", "port": 19002},
                    },
                }
            )
        )
        _cfg, accounts, _warnings = rc.load_rotation_config(path)
        self.assertEqual(accounts["primary"].budget, rot.Budget(24.0, 168.0, 8))

    def test_flat_budget_keys_still_parsed(self):
        # 旧文档示例把预算三键平铺在账号对象顶层：必须同样生效，
        # 否则用户以为改了预算、实际一直在用默认模板。
        path = self.dir / "flat-budget.json"
        path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "accounts": {
                        "primary": {
                            "backend": "colab-a",
                            "port": 19002,
                            "max_hours_24h": 4,
                            "max_hours_7d": 20,
                            "max_starts_24h": 3,
                        },
                    },
                }
            )
        )
        _cfg, accounts, warnings = rc.load_rotation_config(path)
        self.assertEqual(warnings, [])
        self.assertEqual(accounts["primary"].budget, rot.Budget(4.0, 20.0, 3))


class FakeRuntime:
    def __init__(self):
        self.allocate_calls: list[tuple] = []
        self.bootstraps: list[str] = []
        self.execs: list[str] = []
        self.unassigns: list[tuple] = []
        self.endpoint = "m-s-test"

    def allocate(self, token, accelerator, notebook_hash=None):
        self.allocate_calls.append((token, accelerator, notebook_hash))
        return {
            "endpoint": self.endpoint,
            "proxy_url": "https://proxy.invalid",
            "proxy_token": "proxy-tok",
        }

    def start_keepalive(self, token, endpoint):
        return threading.Event()

    def create_session(self, proxy_url, proxy_token):
        return "kernel-1"

    def execute_code(
        self, proxy_url, proxy_token, kernel_id, code, *, timeout, access_token, endpoint
    ):
        if "__BRIDGE_BOOTSTRAP__" in code:
            self.bootstraps.append(code)
            return OK_STDOUT, "", 0
        if "__BRIDGE_PROBE__" in code:
            return PROBE_ALIVE, "", 0
        self.execs.append(code)
        return OK_STDOUT, "", 0

    def unassign(self, token, endpoint):
        self.unassigns.append((token, endpoint))


class PerLeaseManagerTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.base = Path(self._tmp.name)
        self.store = sch.StateStore(self.base / "state.json")
        self.rt = FakeRuntime()
        self.cfg = el.LeaseConfig(
            bridge_url="https://colab.example/dl/bridge/deadbeef",
            bridge_sha256="deadbeef",
            ttl_s=3600,
            monitor_interval_s=60,
            sync_workspace=False,
            state_file=str(self.base / "colab-lease.json"),
        )
        self.mgr = el.LeaseManager(
            self.store,
            token_for=lambda slug: TOKEN,
            relay_token=RELAY_TOKEN,
            config=self.cfg,
            allocate=self.rt.allocate,
            start_keepalive=self.rt.start_keepalive,
            create_session=self.rt.create_session,
            execute_code=self.rt.execute_code,
            unassign=self.rt.unassign,
        )

    def tearDown(self):
        self._tmp.cleanup()

    def test_active_and_warm_coexist_with_own_names(self):
        active = self.mgr.create("primary", name="colab-a", role="active", async_=False)
        warm = self.mgr.create("cozzy1141", name="colab-b", role="warm", async_=False)
        self.assertEqual(active["status"], "active")
        self.assertEqual(warm["status"], "active")
        self.assertEqual(warm["role"], "warm")
        self.assertEqual(active["name"], "colab-a")
        # 两个租约的 notebook hash 不同：各占各的 runtime 槽位。
        hashes = [c[2] for c in self.rt.allocate_calls]
        self.assertEqual(len(hashes), 2)
        self.assertNotEqual(hashes[0], hashes[1])
        # warm 的 bootstrap 脚本里是它自己的 backend 名。
        self.assertTrue(any("colab-b" in code for code in self.rt.bootstraps))
        self.assertTrue(any("colab-a" in code for code in self.rt.bootstraps))

    def test_same_name_conflict_and_same_account_conflict(self):
        self.mgr.create("primary", name="colab-a", async_=False)
        with self.assertRaises(el.LeaseConflict):
            self.mgr.create("cozzy1141", name="colab-a", async_=False)
        with self.assertRaises(el.LeaseConflict):
            self.mgr.create("primary", name="colab-c", async_=False)

    def test_invalid_role_rejected(self):
        with self.assertRaises(el.LeaseError):
            self.mgr.create("primary", name="colab-a", role="bogus", async_=False)

    def test_role_methods(self):
        # promote 的契约是“只有 warm 能接棒”；这里用 warm 租约验证接棒路径。
        rec = self.mgr.create("primary", name="colab-a", role="warm", async_=False)
        with self.assertRaises(el.LeaseNotFound):
            self.mgr.promote("0" * 12)
        drained = self.mgr.mark_draining(rec["id"])
        self.assertTrue(drained["draining"])
        self.assertIsNotNone(drained["draining_since"])
        cleared = self.mgr.clear_draining(rec["id"])
        self.assertFalse(cleared["draining"])
        promoted = self.mgr.promote(rec["id"])
        self.assertEqual(promoted["role"], "active")
        self.assertEqual(self.mgr.find_by_name("colab-a")["id"], rec["id"])
        self.assertIsNone(self.mgr.find_by_name("colab-z"))
        stopped = self.mgr.stop(rec["id"], async_=False)
        self.assertEqual(stopped["status"], "stopped")
        with self.assertRaises(el.LeaseBadState):
            self.mgr.mark_draining(rec["id"])

    def test_publish_uses_per_lease_backend(self):
        self.mgr.create("primary", name="colab-a", async_=False)
        self.mgr.create("cozzy1141", name="colab-b", role="warm", async_=False)
        doc = json.loads((self.base / "colab-lease.json").read_text())
        by_backend = {row["backend"]: row for row in doc["leases"]}
        self.assertEqual(set(by_backend), {"colab-a", "colab-b"})
        self.assertEqual(by_backend["colab-a"]["role"], "active")
        self.assertEqual(by_backend["colab-b"]["role"], "warm")
        self.assertEqual(by_backend["colab-b"]["account"], "cozzy1141")

    def test_release_runtime(self):
        rec = self.mgr.create("primary", name="colab-a", async_=False)
        with self.assertRaises(el.LeaseBadState):
            self.mgr.release_runtime(rec["id"])
        self.mgr.stop(rec["id"], async_=False)
        released = self.mgr.release_runtime(rec["id"])
        self.assertTrue(released["unassigned"])
        self.assertEqual(self.rt.unassigns, [(TOKEN, "m-s-test")])
        # 已释放时幂等，不重复调远端。
        self.mgr.release_runtime(rec["id"])
        self.assertEqual(len(self.rt.unassigns), 1)


class ProxyHandoffTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.config_path = self.dir / "rotation.json"
        self.state_path = self.dir / "state" / "rotation.json"
        self.control_path = self.dir / "state" / "colab-proxy.json"
        self.status_path = self.dir / "state" / "colab-proxy-status.json"
        write_config(self.config_path)
        self.up_a, self.port_a = await self._upstream("A")
        self.up_b, self.port_b = await self._upstream("B")
        self.proxy = cp.ColabProxy(
            "127.0.0.1",
            0,
            {
                "colab-a": cp.Upstream("colab-a", "127.0.0.1", self.port_a),
                "colab-b": cp.Upstream("colab-b", "127.0.0.1", self.port_b),
            },
            self.control_path,
            self.status_path,
            default_target="colab-a",
            poll_s=0.05,
        )
        self.port = await self.proxy.start()

    async def asyncTearDown(self) -> None:
        await self.proxy.stop()
        for srv in (self.up_a, self.up_b):
            srv.close()
            await srv.wait_closed()
        self.tmp.cleanup()

    async def _upstream(self, label: str):
        async def handler(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            writer.write(label.encode() + b":")
            await writer.drain()
            try:
                while True:
                    data = await reader.read(1024)
                    if not data:
                        break
                    writer.write(label.encode() + b":" + data)
                    await writer.drain()
            except (ConnectionError, asyncio.CancelledError):
                pass
            finally:
                try:
                    writer.close()
                except Exception:  # noqa: BLE001
                    pass

        srv = await asyncio.start_server(handler, "127.0.0.1", 0)
        return srv, srv.sockets[0].getsockname()[1]

    async def _wait_status(self, pred, timeout: float = 3.0) -> dict:
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        last = None
        while loop.time() < end:
            try:
                last = json.loads(self.status_path.read_text())
            except (OSError, json.JSONDecodeError):
                last = None
            if last and pred(last):
                return last
            await asyncio.sleep(0.02)
        self.fail(f"status condition not met; last={last}")

    async def test_controller_handoff_routes_new_connections_to_warm(self):
        # 旧连接先建立，钉在 colab-a。
        r1, w1 = await asyncio.open_connection("127.0.0.1", self.port)
        self.assertEqual(await r1.readexactly(2), b"A:")
        # warm 就绪 → 控制器 tick：MarkDraining + 写 control target=colab-b。
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 3500),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        ctl = rc.RotationController(
            mgr,
            config_path=self.config_path,
            state_path=self.state_path,
            proxy_control_path=self.control_path,
            proxy_status_path=self.status_path,
            accounts_provider=lambda: account_dicts("primary", "cozzy1141"),
            now=lambda: NOW,
        )
        ctl.tick(NOW)
        await self._wait_status(lambda d: d.get("generation") == 1)
        # 旧连接仍走 A。
        w1.write(b"x")
        await w1.drain()
        self.assertEqual(await r1.readexactly(3), b"A:x")
        # 新连接走 B。
        r2, w2 = await asyncio.open_connection("127.0.0.1", self.port)
        self.assertEqual(await r2.readexactly(2), b"B:")
        w1.close()
        w2.close()
        await w1.wait_closed()
        await w2.wait_closed()


class PoolControllerTest(unittest.TestCase):
    """pool 控制面接线：control v2、targets 摘挂、负载源退回。"""

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.config_path = self.dir / "rotation.json"
        self.state_path = self.dir / "state" / "rotation.json"
        self.control_path = self.dir / "state" / "colab-proxy.json"
        self.status_path = self.dir / "state" / "colab-proxy-status.json"
        write_config(self.config_path)

    def tearDown(self):
        logging_setup.reset("rotation")
        self._tmp.cleanup()

    def _controller(self, mgr, **kw):
        kw.setdefault(
            "accounts_provider", lambda: account_dicts("primary", "cozzy1141", "cozzy1147")
        )
        return rc.RotationController(
            mgr,
            config_path=self.config_path,
            state_path=self.state_path,
            proxy_control_path=self.control_path,
            proxy_status_path=self.status_path,
            now=lambda: NOW,
            **kw,
        )

    def _write_control(self, *, target="colab-a", targets=None, generation=1, mode=None):
        targets = targets or [target]
        self.control_path.parent.mkdir(parents=True, exist_ok=True)
        self.control_path.write_text(
            json.dumps(
                {
                    "version": 2,
                    "mode": mode or ("balance" if len(targets) > 1 else "single"),
                    "target": target,
                    "targets": targets,
                    "weights": {name: 1.0 for name in targets},
                    "generation": generation,
                    "updated": NOW,
                }
            )
        )

    def _control(self) -> dict:
        return json.loads(self.control_path.read_text())

    def _state(self) -> dict:
        return json.loads(self.state_path.read_text())

    def _enable_pool_three_accounts(self, **pool_cfg) -> None:
        # b/c 同时入池；cozzy1147 不在 write_config 的默认账号表里，补上。
        doc = json.loads(self.config_path.read_text())
        doc["accounts"]["cozzy1147"] = {
            "backend": "colab-c",
            "port": 19004,
            "budget": generous_budget(),
        }
        # min_serving=1：这些用例测 pool 接线，不测常驻容量下限。
        doc["pool"] = {
            "enabled": True,
            "scale_out_load_per_cpu": 7.5,
            "min_serving": 1,
            **pool_cfg,
        }
        self.config_path.write_text(json.dumps(doc))

    def test_config_pool_defaults_and_overrides(self):
        cfg, _accounts, _warnings = rc.load_rotation_config(self.config_path)
        self.assertFalse(cfg.pool.enabled)
        self.assertFalse(hasattr(cfg.pool, "max_pool"), "池不设固定上限，配置里没有 max_pool")
        self.assertEqual(cfg.pool.scale_out_load_per_cpu, 3.5)
        self.assertEqual(cfg.pool.scale_out_ticks, 3)
        self.assertEqual(cfg.pool.scale_in_load_per_cpu, 1.5)
        self.assertEqual(cfg.pool.scale_in_minutes, 10.0)
        self.assertEqual(cfg.pool.drain_timeout_s, 600.0)

        write_config(
            self.config_path,
            pool={
                "enabled": True,
                "scale_out_load_per_cpu": 2.5,
                "scale_out_ticks": 5,
                "scale_in_load_per_cpu": 1.0,
                "scale_in_minutes": 20,
                "drain_timeout_s": 450,
            },
        )
        cfg, _accounts, warnings = rc.load_rotation_config(self.config_path)
        self.assertTrue(cfg.pool.enabled)
        self.assertEqual(cfg.pool.scale_out_load_per_cpu, 2.5)
        self.assertEqual(cfg.pool.scale_out_ticks, 5)
        self.assertEqual(cfg.pool.scale_in_load_per_cpu, 1.0)
        self.assertEqual(cfg.pool.scale_in_minutes, 20.0)
        self.assertEqual(cfg.pool.drain_timeout_s, 450.0)
        self.assertEqual(warnings, [])

    def test_config_pool_invalid_fields_warn_and_default(self):
        write_config(
            self.config_path,
            pool={"enabled": "yes", "scale_out_ticks": 0, "scale_in_minutes": "soon"},
        )
        cfg, _accounts, warnings = rc.load_rotation_config(self.config_path)
        self.assertFalse(cfg.pool.enabled)
        self.assertEqual(cfg.pool.scale_out_ticks, 3)
        self.assertEqual(cfg.pool.scale_in_minutes, 10.0)
        self.assertTrue(len(warnings) >= 3)

    def test_backend_load_reads_health_then_falls_back_to_proxy_connections(self):
        write_config(self.config_path, pool={"enabled": True})
        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        self.status_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "target": "colab-a",
                    "generation": 1,
                    "connections": {"colab-a": 2, "colab-b": 0},
                    "updated": NOW,
                }
            )
        )
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        ctl = self._controller(mgr)
        ctl._read_backend_health = lambda host, port: (
            {"load1": 4.0, "cpu": 2.0, "sessions": 3, "max_sessions": 8} if port == 19002 else None
        )
        load = ctl._backend_load(NOW)
        self.assertEqual(load["colab-a"]["source"], "health")
        self.assertEqual(load["colab-a"]["load_per_cpu"], 2.0)
        self.assertEqual(load["colab-a"]["sessions"], 3)
        self.assertEqual(load["colab-a"]["max_sessions"], 8)
        self.assertEqual(load["colab-a"]["connections"], 2)
        self.assertEqual(load["colab-b"]["source"], "proxy")
        self.assertEqual(load["colab-b"]["connections"], 0)
        self.assertIsNone(load["colab-b"].get("load1"))

    def test_backend_load_is_none_when_pool_disabled(self):
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        ctl = self._controller(mgr)
        self.assertIsNone(ctl._backend_load(NOW))

    def test_scale_out_creates_pool_lease_and_adds_proxy_target(self):
        write_config(self.config_path, pool={"enabled": True, "scale_out_ticks": 3})
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        load = {
            "colab-a": {
                "load1": 8.0,
                "cpu": 1.0,
                "sessions": 4,
                "max_sessions": 8,
                "hot_ticks": 3,
                "reject_ticks": 0,
            }
        }
        ctl = self._controller(mgr, backend_load_provider=lambda: load)
        plan = ctl.tick(NOW)

        creates = [a for a in plan.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual(len(creates), 1)
        self.assertEqual(creates[0].role, rot.ROLE_POOL)
        self.assertEqual(mgr.calls, [("create", "cozzy1141", "colab-b", "pool", 21600.0)])
        control = self._control()
        self.assertEqual(control["version"], 2)
        self.assertEqual(control["target"], "colab-a", "扩容不能改 active 的 target")
        self.assertEqual(control["targets"], ["colab-a", "colab-b"])
        self.assertEqual(control["mode"], "balance")
        # 动态权重随负载一起写入：targets 变化 + weights 变化各 bump 一次。
        self.assertEqual(control["generation"], 2)
        self.assertAlmostEqual(control["weights"]["colab-a"], 4 / 9)
        self.assertEqual(control["weights"]["colab-b"], 1.0)  # 新成员无负载信号
        state = self._state()
        self.assertEqual([p["backend"] for p in state["pool"]], ["colab-b"])
        self.assertTrue(state["config"]["pool"]["enabled"])

    def test_scale_out_after_three_consecutive_hot_ticks(self):
        # 原始健康快照只有 load1/cpu：连续计数必须由控制器跨 tick 维护。
        write_config(self.config_path, pool={"enabled": True, "scale_out_ticks": 3})
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        load = {"colab-a": {"load1": 8.0, "cpu": 1.0, "sessions": 1, "max_sessions": 8}}
        ctl = self._controller(mgr, backend_load_provider=lambda: load)

        ctl.tick(NOW)
        ctl.tick(NOW + 30)
        self.assertEqual(mgr.calls, [], "热 2 个 tick 不能扩容")
        ctl.tick(NOW + 60)
        self.assertIn(("create", "cozzy1141", "colab-b", "pool", 21600.0), mgr.calls)
        self.assertEqual(self._control()["targets"], ["colab-a", "colab-b"])

    def test_dynamic_weights_follow_load_and_are_echoed(self):
        # 15:51 实测口径：b 13 核负载/13 空闲 → 0.93；c 2.6/23 → 6.39（未到上限）。
        self._enable_pool_three_accounts()
        self._write_control(
            target="colab-a", targets=["colab-a", "colab-b", "colab-c"], generation=1
        )
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 20000),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_POOL),
                lease_row("L3", "cozzy1147", "colab-c", role=rot.ROLE_POOL),
            ]
        )
        load = {
            "colab-a": {"load1": 0.2, "cpu": 1.0, "sessions": 1, "max_sessions": 8},
            "colab-b": {"load1": 26.0, "cpu": 2.0, "sessions": 1, "max_sessions": 14},
            "colab-c": {"load1": 5.2, "cpu": 2.0, "sessions": 3, "max_sessions": 26},
        }
        ctl = self._controller(mgr, backend_load_provider=lambda: load)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.actions, [], "1 个热 tick 不足以扩容")

        control = self._control()
        weights = control["weights"]
        self.assertAlmostEqual(weights["colab-b"], 13 / 14)
        self.assertAlmostEqual(weights["colab-c"], 23 / 3.6)
        self.assertLess(weights["colab-b"], weights["colab-c"])
        state = self._state()
        self.assertEqual(state["proxy"]["weights"], weights)
        self.assertEqual(
            state["proxy"]["weight_inputs"]["colab-b"]["load_per_cpu"], 13.0
        )
        self.assertEqual(
            state["proxy"]["weight_inputs"]["colab-c"]["free_sessions"], 23.0
        )

    def test_missing_load_falls_back_to_weight_one(self):
        self._enable_pool_three_accounts()
        self._write_control(target="colab-a", targets=["colab-a", "colab-b"], generation=1)
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 20000),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_POOL),
            ]
        )
        # colab-b 完全没有负载快照：绝不猜，权重回落 1.0。
        load = {"colab-a": {"load1": 1.0, "cpu": 1.0, "sessions": 2, "max_sessions": 8}}
        ctl = self._controller(mgr, backend_load_provider=lambda: load)
        ctl.tick(NOW)
        self.assertEqual(self._control()["weights"]["colab-b"], 1.0)
        self.assertIsNone(self._state()["proxy"]["weight_inputs"]["colab-b"]["load_per_cpu"])

    def test_unreachable_backend_gets_zero_weight(self):
        # 健康探活失败（source="proxy"，relay 端口无响应/503）的后端权重为 0，
        # 代理将其摘出 _active，不再把新连接送给死后端；健康端权重不受影响。
        self._enable_pool_three_accounts()
        self._write_control(target="colab-a", targets=["colab-a", "colab-b"], generation=1)
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 20000),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_POOL),
            ]
        )
        load = {
            "colab-a": {"load1": 1.0, "cpu": 1.0, "sessions": 2, "max_sessions": 8, "source": "health"},
            "colab-b": {"source": "proxy", "sessions": 0},
        }
        ctl = self._controller(mgr, backend_load_provider=lambda: load)
        ctl.tick(NOW)
        self.assertEqual(self._control()["weights"]["colab-b"], 0.0)
        self.assertTrue(self._state()["proxy"]["weight_inputs"]["colab-b"]["unreachable"])
        self.assertGreater(self._control()["weights"]["colab-a"], 0.0)

    def test_all_zero_weights_keep_previous_set(self):
        self._enable_pool_three_accounts()
        self._write_control(target="colab-a", targets=["colab-a", "colab-b"], generation=1)
        mgr = FakeLeaseManager([lease_row("L1", "primary", "colab-a")])
        ctl = self._controller(mgr)
        self.assertFalse(
            ctl._set_proxy_targets(
                "balance", ["colab-a", "colab-b"], {"colab-a": 0, "colab-b": 0}, NOW
            )
        )
        control = self._control()
        self.assertEqual(control["generation"], 1)
        self.assertEqual(control["weights"], {"colab-a": 1.0, "colab-b": 1.0})
        self.assertTrue(
            any(a["kind"] == "proxy_all_zero_weights" for a in ctl._alerts)
        )

    def test_rotation_actions_preserve_pool_targets(self):
        # 轮转建 warm 时 pool 让路，但 control 里已有的 pool target 不能丢。
        write_config(self.config_path, pool={"enabled": True})
        self._write_control(target="colab-a", targets=["colab-a", "colab-b"])
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 3500),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_POOL),
            ]
        )
        ctl = self._controller(mgr, backend_load_provider=lambda: {})
        plan = ctl.tick(NOW)
        creates = [a for a in plan.actions if isinstance(a, rot.CreateLease)]
        self.assertEqual([(c.account, c.role) for c in creates], [("cozzy1147", rot.ROLE_WARM)])
        control = self._control()
        self.assertEqual(control["target"], "colab-a")
        self.assertEqual(control["targets"], ["colab-a", "colab-b"])
        self.assertEqual(control["generation"], 1, "没有变化时不应 bump generation")

    def test_scale_in_removes_target_before_marking_draining(self):
        write_config(self.config_path, pool={"enabled": True, "scale_in_minutes": 10})
        self._write_control(target="colab-a", targets=["colab-a", "colab-b"])
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 20000),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_POOL),
            ]
        )
        load = {
            "colab-a": {"load1": 0.2, "cpu": 1.0, "sessions": 0, "max_sessions": 8},
            "colab-b": {
                "load1": 0.5,
                "cpu": 1.0,
                "sessions": 1,
                "max_sessions": 8,
                "low_since": NOW - 700,
                "connections": 0,
            },
        }
        ctl = self._controller(mgr, backend_load_provider=lambda: load)
        plan = ctl.tick(NOW)

        self.assertEqual([type(a).__name__ for a in plan.actions], ["MarkDraining"])
        self.assertIn(("mark_draining", "L2"), mgr.calls)
        control = self._control()
        self.assertEqual(control["target"], "colab-a")
        self.assertEqual(control["targets"], ["colab-a"])
        self.assertEqual(control["generation"], 2)
        self.assertEqual(mgr._find("L2")["draining"], True)
        self.assertFalse(mgr._find("L1")["draining"], "active 不能因为缩容被 drain")

    def test_pool_stop_removes_target_before_stop(self):
        write_config(self.config_path, pool={"enabled": True, "drain_timeout_s": 600})
        self._write_control(target="colab-a", targets=["colab-a", "colab-b"])
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", expires_at=NOW + 20000),
                lease_row(
                    "L2",
                    "cozzy1141",
                    "colab-b",
                    role=rot.ROLE_POOL,
                    draining=True,
                    draining_since=NOW - 601,
                ),
            ]
        )
        load = {"colab-b": {"connections": 5}}
        ctl = self._controller(mgr, backend_load_provider=lambda: load)
        plan = ctl.tick(NOW)

        self.assertEqual([type(a).__name__ for a in plan.actions], ["StopLease"])
        self.assertIn(("stop", "L2", False, "rotation"), mgr.calls)
        control = self._control()
        self.assertEqual(control["target"], "colab-a")
        self.assertEqual(control["targets"], ["colab-a"])
        self.assertEqual(control["generation"], 2)
        self.assertEqual(mgr._find("L1")["status"], "active", "active 永不因 pool 缩容被停")

    def test_pool_leases_do_not_trigger_duplicate_active_cleanup(self):
        # 两个 pool 成员 + 一个 active：pool 不能被当成重复 active 停掉。
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a", created=NOW - 5000),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_POOL),
                lease_row("L3", "cozzy1147", "colab-c", role=rot.ROLE_POOL),
            ]
        )
        ctl = self._controller(mgr)
        plan = ctl.tick(NOW)
        self.assertEqual(plan.actions, [])
        self.assertEqual(mgr.calls, [])


if __name__ == "__main__":
    unittest.main()


class ChurnP0ControllerTest(ControllerTest):
    """COLAB-CHURN-P0：短命退避升级（P0-1）与执行层预算兜底（P0-2）。"""

    def test_short_lived_deaths_escalate_and_persist(self):
        ctl = self._controller(FakeLeaseManager())
        delays = []
        for i in range(3):
            row = lease_row(
                f"S{i}",
                "primary",
                "colab-a",
                status=rot.LOST,
                created=NOW - 300,
                started=NOW - 300,
                finished=NOW - 10 - i,
                death_confirmed=True,
            )
            leases = ctl._lease_views([row])
            ctl._update_bringup_backoff(NOW - i, leases)
            delays.append(ctl._short_lived["primary"]["until"] - (NOW - i))
        self.assertEqual(delays[0], 120.0)
        self.assertEqual(delays[1], 600.0)
        self.assertGreaterEqual(delays[2], 7200.0)
        # 连续次数必须落盘，重启后继续升级而不是重新从 120s 开始。
        ctl.tick(NOW)
        state = self._state()
        self.assertEqual(state["short_lived_backoff"]["primary"]["failures"], 3)
        self.assertGreaterEqual(
            state["death_backoff"]["primary"]["until"] - NOW, 7000.0
        )

    def test_long_lived_death_resets_short_lived_counter(self):
        ctl = self._controller(FakeLeaseManager())
        short = lease_row(
            "S1", "primary", "colab-a", status=rot.LOST,
            created=NOW - 300, started=NOW - 300, finished=NOW - 5,
            death_confirmed=True,
        )
        ctl._update_bringup_backoff(NOW, ctl._lease_views([short]))
        self.assertEqual(ctl._short_lived["primary"]["failures"], 1)
        long = lease_row(
            "L1", "primary", "colab-a", status=rot.LOST,
            created=NOW - 4000, started=NOW - 4000, finished=NOW - 1,
            death_confirmed=True,
        )
        ctl._update_bringup_backoff(NOW + 10, ctl._lease_views([long]))
        self.assertNotIn("primary", ctl._short_lived, "活过 900s 的死亡应清零短命计数")
        self.assertEqual(
            ctl._death_backoff["primary"]["until"] - (NOW + 10), rot.DEATH_BACKOFF_S
        )

    def test_active_short_lived_does_not_reset_counter_trips_rest(self):
        """P0-1 回归：ACTIVE 但存活 <900s 不得清零，3 连短命必须休整。

        生产主循环是「替换租约 READY → 只看一眼 ACTIVE → 300s 后死亡」。
        修复前 ACTIVE 无条件 pop，failures 永远回到 1，≥7200s 休整不触发。
        """
        ctl = self._controller(FakeLeaseManager())
        delays = []
        for i in range(3):
            t = NOW + i * 1000
            expected = i  # ACTIVE 观察前已有的连续短命次数：0/1/2
            active = lease_row(
                f"A{i}",
                "primary",
                "colab-a",
                created=t - 350,
                started=t - 350,
            )
            ctl._update_bringup_backoff(t, ctl._lease_views([active]))
            self.assertEqual(
                (ctl._short_lived.get("primary") or {}).get("failures", 0),
                expected,
                "ACTIVE 存活 <900s 不得清零短命计数",
            )
            dead = lease_row(
                f"A{i}",
                "primary",
                "colab-a",
                status=rot.LOST,
                created=t - 350,
                started=t - 350,
                finished=t - 50,
                death_confirmed=True,
            )
            ctl._update_bringup_backoff(t + 10, ctl._lease_views([dead]))
            delays.append(ctl._short_lived["primary"]["until"] - (t + 10))

        self.assertEqual(delays[0], 120.0)
        self.assertEqual(delays[1], 600.0)
        self.assertGreaterEqual(delays[2], 7200.0)
        self.assertEqual(ctl._short_lived["primary"]["failures"], 3)
        self.assertEqual(ctl._short_lived["primary"]["last_lease"], "A2")

    def test_active_long_enough_clears_short_lived_counter(self):
        """等价存活证明：ACTIVE 活满 900s 才算该账号能跑久，可以清零。"""
        ctl = self._controller(FakeLeaseManager())
        short = lease_row(
            "S1", "primary", "colab-a", status=rot.LOST,
            created=NOW - 300, started=NOW - 300, finished=NOW - 5,
            death_confirmed=True,
        )
        ctl._update_bringup_backoff(NOW, ctl._lease_views([short]))
        self.assertEqual(ctl._short_lived["primary"]["failures"], 1)

        old = lease_row(
            "A1", "primary", "colab-a",
            created=NOW - 1200, started=NOW - 900,
        )
        ctl._update_bringup_backoff(NOW + 5, ctl._lease_views([old]))
        self.assertNotIn("primary", ctl._short_lived)

    def test_active_unknown_age_does_not_clear_short_lived_counter(self):
        """ACTIVE 但年龄未知不构成存活证明，计数必须保留。"""
        ctl = self._controller(FakeLeaseManager())
        short = lease_row(
            "S1", "primary", "colab-a", status=rot.LOST,
            created=NOW - 300, started=NOW - 300, finished=NOW - 5,
            death_confirmed=True,
        )
        ctl._update_bringup_backoff(NOW, ctl._lease_views([short]))
        unknown = lease_row(
            "A1", "primary", "colab-a", created=0, started=None,
        )
        ctl._update_bringup_backoff(NOW + 5, ctl._lease_views([unknown]))
        self.assertEqual(ctl._short_lived["primary"]["failures"], 1)

    def test_execute_create_blocked_by_budget(self):
        write_config(
            self.config_path,
            accounts={
                "primary": {
                    "backend": "colab-a",
                    "port": 19002,
                    "budget": {"max_hours_24h": 8, "max_hours_7d": 40, "max_starts_24h": 1},
                },
            },
        )
        mgr = FakeLeaseManager()
        ctl = self._controller(mgr, accounts_provider=lambda: account_dicts("primary"))
        ctl._ledgers.setdefault("primary", rot.UsageLedger()).record_start(NOW - 10)
        ctl._execute_one(
            rot.CreateLease("primary", "colab-a", 3600.0, rot.ROLE_POOL),
            rot.Plan(now=NOW),
            NOW,
        )
        self.assertEqual(mgr.calls, [], "预算打顶的账号即使拿到 CreateLease 也不能执行")
        self.assertTrue(
            any(a.get("kind") == "budget_blocked" for a in ctl._alerts),
            f"应留下 budget_blocked 告警：{ctl._alerts}",
        )

    def test_creates_last_hour_counts_recent_leases(self):
        ctl = self._controller(FakeLeaseManager())
        rows = [
            {"created": NOW - 10},
            {"created": NOW - 3500},
            {"created": NOW - 3600 * 2},
            {"created": None},
            {"created": "bad"},
        ]
        self.assertEqual(ctl._creates_last_hour(NOW, rows), 2)

    def test_max_creates_per_hour_config_default_and_override(self):
        ctl = self._controller(FakeLeaseManager())
        self.assertEqual(ctl.config.max_creates_per_hour, 8)
        write_config(self.config_path, max_creates_per_hour=3)
        ctl = self._controller(FakeLeaseManager())
        self.assertEqual(ctl.config.max_creates_per_hour, 3)
