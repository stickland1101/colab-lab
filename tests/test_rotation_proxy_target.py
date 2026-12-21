#!/usr/bin/env python3
"""ROTATION-PROXY-TARGET：代理 target 必须按实际 backend + 执行端连通性选。

2026-12-08 事故：control target=colab-a/8664，但 19006 已无执行端（503 空
响应）；实际有执行端的是 serve 注册名 ``colab``（19002）与 warm ``colab-i``
（19017）。rotation 只看 lease.status=active + account_backends 映射，故未
retarget，19000 随之 503。本文件全部离线：假租约 + 注入 relay-status/探活，
不 sleep、不 retry、不 Skip、不放宽断言。
"""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "harness"))

import logging_setup  # noqa: E402
import rotation as rot  # noqa: E402
import rotation_controller as rc  # noqa: E402

NOW = 4_000_000.0


def budget() -> dict:
    return {"max_hours_24h": 8, "max_hours_7d": 40, "max_starts_24h": 10}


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
    role: str = rot.ROLE_ACTIVE,
    created: float = NOW - 10000,
) -> dict:
    return {
        "id": lid,
        "account": account,
        "name": name,
        "status": rot.ACTIVE,
        "role": role,
        "created": created,
        "started": created,
        "expires_at": NOW + 20000,
        "draining": False,
        "draining_since": None,
        "finished": None,
        "unassigned": False,
    }


class FakeLeaseManager:
    def __init__(self, rows: list[dict]) -> None:
        self.rows = [dict(r) for r in rows]

    def list(self) -> list[dict]:
        return [dict(r) for r in self.rows]


class ProxyTargetFixture(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self._tmp.name)
        self.config_path = self.dir / "rotation.json"
        self.state_path = self.dir / "state" / "rotation.json"
        self.control_path = self.dir / "state" / "colab-proxy.json"
        self.status_path = self.dir / "state" / "colab-proxy-status.json"
        self.account_map_path = self.dir / "state" / "account-backends.json"
        self.relay_status_path = self.dir / "state" / "relay-status.json"
        self.policy_dir = self.dir / "policies"
        self.policy_dir.mkdir()
        self.write_config()
        self.write_control("colab-a", 7)

    def tearDown(self) -> None:
        logging_setup.reset("rotation")
        self._tmp.cleanup()

    def write_config(self, warm_backend: str = "colab-b", warm_port: int = 19003) -> None:
        self.config_path.write_text(
            json.dumps(
                {
                    "enabled": True,
                    "lead_s": 3600,
                    "window_s": 21600,
                    "pool": {"min_serving": 1},
                    "accounts": {
                        "primary": {
                            "backend": "colab-a",
                            "port": 19002,
                            "budget": budget(),
                        },
                        "cozzy1141": {
                            "backend": warm_backend,
                            "port": warm_port,
                            "budget": budget(),
                        },
                    },
                }
            )
        )

    def write_control(self, target: str, generation: int) -> None:
        self.control_path.parent.mkdir(parents=True, exist_ok=True)
        self.control_path.write_text(
            json.dumps(
                {
                    "version": 2,
                    "mode": "single",
                    "target": target,
                    "targets": [target],
                    "weights": {target: 1.0},
                    "generation": generation,
                    "updated": NOW - 1,
                }
            )
        )

    def write_relay(self, states: list[dict], agents: list[dict]) -> None:
        self.relay_status_path.parent.mkdir(parents=True, exist_ok=True)
        self.relay_status_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "updated": NOW,
                    "groups": [
                        {
                            "id": "18881",
                            "listen": "127.0.0.1:18881",
                            "agents": agents,
                            "backend_states": states,
                        }
                    ],
                }
            )
        )

    def controller(self, mgr: FakeLeaseManager, probe) -> rc.RotationController:
        return rc.RotationController(
            mgr,
            config_path=self.config_path,
            state_path=self.state_path,
            proxy_control_path=self.control_path,
            proxy_status_path=self.status_path,
            account_map_path=self.account_map_path,
            accounts_provider=lambda: account_dicts("primary", "cozzy1141"),
            reachability_provider=probe,
            relay_status_path=self.relay_status_path,
            relay_policy_dir=self.policy_dir,
            now=lambda: NOW,
        )

    def state(self) -> dict:
        return json.loads(self.state_path.read_text())

    def control(self) -> dict:
        return json.loads(self.control_path.read_text())


class TargetSelectionTest(ProxyTargetFixture):
    def test_dead_current_target_retargets_to_warm(self):
        # 当前 target colab-a 的 19006 无执行端；active 租约也还在旧名字上，
        # warm colab-b 有连接执行端。即使 active.status=active 也必须切 warm。
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a"),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        self.write_relay(
            [
                {"name": "colab-a", "addr": "127.0.0.1:19006", "listen": True},
                {"name": "colab-b", "addr": "127.0.0.1:19003", "listen": True},
            ],
            [{"backend": "colab-b"}],
        )
        ctl = self.controller(mgr, lambda host, port: port == 19003)
        plan = ctl.tick(NOW)

        self.assertEqual([type(a).__name__ for a in plan.actions], [])
        control = self.control()
        self.assertEqual(control["target"], "colab-b")
        self.assertEqual(control["generation"], 8)
        self.assertEqual(self.state()["proxy"]["target"], "colab-b")
        alerts = [a for a in self.state()["alerts"] if a["kind"] == "proxy_target_retarget"]
        self.assertEqual(len(alerts), 1)
        self.assertIn("colab-a", alerts[0]["message"])
        self.assertIn("colab-b", alerts[0]["message"])

    def test_actual_backend_wins_over_mismatched_account_mapping(self):
        # primary 映射是 colab-a(19006)，但 serve 注册名是 colab(19002)；
        # relay agents 与 /v1/health 都证明 colab 有执行端、colab-a 没有。
        self.write_config(warm_backend="colab-i", warm_port=19017)
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab"),
                lease_row("L2", "cozzy1141", "colab-i", role=rot.ROLE_WARM),
            ]
        )
        self.write_relay(
            [
                {"name": "colab-a", "addr": "127.0.0.1:19006", "listen": True},
                {"name": "colab", "addr": "127.0.0.1:19002", "listen": True},
                {"name": "colab-i", "addr": "127.0.0.1:19017", "listen": True},
            ],
            [{"backend": "colab"}, {"backend": "colab-i"}],
        )
        ctl = self.controller(mgr, lambda host, port: port in (19002, 19017))
        ctl.tick(NOW)

        control = self.control()
        self.assertEqual(control["target"], "colab")
        self.assertEqual(control["targets"], ["colab"])
        self.assertEqual(control["generation"], 8)
        self.assertEqual(ctl.proxy_upstreams()["colab"], ("127.0.0.1", 19002))
        self.assertEqual(self.state()["proxy"]["target"], "colab")

    def test_healthy_target_does_not_bump_generation(self):
        # target 有连接执行端且 control 已确立 generation：连续 tick 不写 control。
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a"),
                lease_row("L2", "cozzy1141", "colab-b", role=rot.ROLE_WARM),
            ]
        )
        self.write_relay(
            [
                {"name": "colab-a", "addr": "127.0.0.1:19006", "listen": True},
                {"name": "colab-b", "addr": "127.0.0.1:19003", "listen": True},
            ],
            [{"backend": "colab-a"}, {"backend": "colab-b"}],
        )
        ctl = self.controller(mgr, lambda host, port: True)
        first = ctl.tick(NOW)
        second = ctl.tick(NOW)

        self.assertEqual([type(a).__name__ for a in first.actions], [])
        self.assertEqual([type(a).__name__ for a in second.actions], [])
        control = self.control()
        self.assertEqual(control["target"], "colab-a")
        self.assertEqual(control["generation"], 7)
        self.assertFalse(
            [a for a in self.state()["alerts"] if a["kind"] == "proxy_target_retarget"]
        )

    def test_newer_manual_control_is_not_overwritten(self):
        # 控制器内存仍是 8664/colab-a；人工已把 control 写成 8665/colab-i。
        # 下一 tick 必须先同步，再判 target 健康，不能把坏 target 写回去。
        self.write_config(warm_backend="colab-i", warm_port=19017)
        mgr = FakeLeaseManager(
            [
                lease_row("L1", "primary", "colab-a"),
                lease_row("L2", "cozzy1141", "colab-i", role=rot.ROLE_WARM),
            ]
        )
        # 旧 target colab-a 已无执行端，人工写过去的 colab-i 才是健康的；
        # 若控制器不刷新视图，会把 generation 再 bump 一次（8666）。
        # 恰好本轮 draining 交接：旧逻辑会按内存里的 8664 再写一次 warm，
        # 把人工 8665 覆盖成 8666（代理随后按 stale generation 拒收）。
        mgr.rows[0]["draining"] = True
        ctl = self.controller(mgr, lambda host, port: port == 19017)
        self.assertEqual(ctl._proxy_generation, 7)
        self.write_control("colab-i", 8665)
        ctl.tick(NOW)

        control = self.control()
        self.assertEqual(control["target"], "colab-i")
        self.assertEqual(control["generation"], 8665)
        self.assertFalse(
            [a for a in self.state()["alerts"] if a["kind"] == "proxy_target_retarget"]
        )

    def test_agents_evidence_does_not_leak_across_groups(self):
        # 2026-12-22 thin3：relay-status 可含多个 group（colab relay 18881 /
        # kaggle relay 18882 各一个）。一个 group 的 agents 列表不能替另一个
        # 没给 agents 的 group 做“没有执行端”的否定判断：那是未知，必须回落
        # 到 /v1/health 探活，而不是把健康后端判死（判死会挡住 successor 接管）。
        self.relay_status_path.parent.mkdir(parents=True, exist_ok=True)

        def write_doc(groups: list[dict]) -> None:
            self.relay_status_path.write_text(
                json.dumps({"version": 1, "updated": NOW, "groups": groups})
            )

        write_doc(
            [
                {
                    "id": "18881",
                    "listen": "127.0.0.1:18881",
                    "agents": [{"backend": "colab-a"}],
                    "backend_states": [
                        {"name": "colab-a", "addr": "127.0.0.1:19002", "listen": True}
                    ],
                },
                {
                    "id": "18882",
                    "listen": "127.0.0.1:18882",
                    # 没有 agents 字段：该 group 的执行端连接数未知。
                    "backend_states": [
                        {"name": "kaggle-x", "addr": "127.0.0.1:19018", "listen": True}
                    ],
                },
            ]
        )
        ev = rc.read_relay_target_evidence(self.relay_status_path, now=NOW)
        self.assertIsNotNone(ev)
        self.assertTrue(ev["colab-a"]["connected"])
        self.assertIsNone(
            ev["kaggle-x"]["connected"],
            "没有 agents 证据的 group 不能因别组 agents 被判 False",
        )

        # 同一 group 内 agents 明确不含 → 仍必须是明确的 False。
        write_doc(
            [
                {
                    "id": "18881",
                    "listen": "127.0.0.1:18881",
                    "agents": [{"backend": "colab-a"}],
                    "backend_states": [
                        {"name": "colab-a", "addr": "127.0.0.1:19002", "listen": True},
                        {"name": "colab-b", "addr": "127.0.0.1:19003", "listen": True},
                    ],
                }
            ]
        )
        ev = rc.read_relay_target_evidence(self.relay_status_path, now=NOW)
        self.assertTrue(ev["colab-a"]["connected"])
        self.assertFalse(ev["colab-b"]["connected"])


if __name__ == "__main__":
    unittest.main()
