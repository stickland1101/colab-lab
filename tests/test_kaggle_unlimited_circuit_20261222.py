#!/usr/bin/env python3
"""FAIL_TO_PASS：0=不限制（默认）+ 短线熔断闭环。

覆盖：
1. `DEFAULT_MAX_STARTS_PER_DAY == 0`，`StartBudget` 默认不设上限；
2. 账号配置缺省 / 显式 0 均为不限制（不再回落成 10）；
3. 控制器对 `max_starts_per_day=0` 账号可连续启动 >10 次；
4. 不限制模式由复用 `supply_policy.record_death` 的短线熔断保护：
   短命死亡即打开熔断并持久化，熔断窗口内不再启动；
5. 显式有限上限（如 10）也复用同一熔断，但保留单次死亡后的接班余量
   （连续 3 次短命死亡才打开）；
6. `rotation.budget_exhausted_reason` 尊重 `max_starts_24h=0` 不限制；
7. 配置注册：`COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY` / `COLAB_LAB_SUPPLY_*`。
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import config  # noqa: E402
import kaggle_lease as kl  # noqa: E402
import rotation as rot  # noqa: E402
import supply_policy as sp  # noqa: E402
import test_kaggle_lease as base  # noqa: E402

T0 = base.T0


def test_default_starts_budget_is_unlimited(tmp_path):
    assert kl.DEFAULT_MAX_STARTS_PER_DAY == 0
    budget = kl.StartBudget(tmp_path / "budget.json")
    for i in range(20):
        assert budget.consume("balsercamps", T0 + i) is True
    assert budget.used("balsercamps", T0 + 19) == 20
    assert budget.remaining("balsercamps", T0 + 19) > 0


def test_accounts_missing_or_zero_limit_mean_unlimited(tmp_path):
    path = tmp_path / "accounts.json"
    path.write_text(
        json.dumps(
            {
                "accounts": [
                    {"slug": "omitted", "token_file": str(tmp_path / "t1")},
                    {
                        "slug": "zero",
                        "max_starts_per_day": 0,
                        "token_file": str(tmp_path / "t2"),
                    },
                ]
            }
        )
    )
    by_slug = {a.slug: a for a in kl.load_accounts(path)}
    assert by_slug["omitted"].max_starts_per_day == 0
    assert by_slug["zero"].max_starts_per_day == 0


def test_unlimited_account_can_start_more_than_ten_times(tmp_path):
    acct = base.make_account(tmp_path, max_starts_per_day=0, max_concurrent=1)
    ctrl, api, _ = base.make_ctrl(tmp_path, [acct], max_starts=0)
    for i in range(15):
        rec = ctrl._start_lease(acct, T0 + i * 60, slot=0)
        assert rec is not None, f"unlimited account blocked at start #{i + 1}"
    assert ctrl.budget.used("balsercamps", T0 + 14 * 60) == 15


def _start_and_die(ctrl, now: float, reason: str = "kernel_error") -> None:
    rec = ctrl._start_lease(ctrl.accounts[0], now, slot=0)
    assert rec is not None
    rec["status"] = kl.LEASE_ACTIVE
    rec["started"] = now
    rec["started_at"] = now
    rec["expires_at"] = int(now + ctrl.cfg.session_max_s)
    rec["drain_at"] = int(now + ctrl.cfg.drain_at_s)
    ctrl.store.upsert(rec)
    ctrl._retire(rec, reason, now + 60, lost=True)


def test_unlimited_circuit_breaker_blocks_short_lived_death_and_persists(tmp_path):
    acct = base.make_account(tmp_path, max_starts_per_day=0, max_concurrent=1)
    ctrl, _api, _ = base.make_ctrl(tmp_path, [acct], max_starts=0)
    _start_and_die(ctrl, T0)
    state_path = tmp_path / "supply-state.json"
    assert state_path.is_file(), "熔断状态必须落盘（跨重启）"
    persisted = sp.SupplyState.load(state_path)
    assert sp.circuit_open(persisted, "kaggle", "balsercamps", T0 + 60)
    blocked = ctrl._start_lease(acct, T0 + 61, slot=0)
    assert blocked is None
    assert ctrl.budget.used("balsercamps", T0 + 61) == 1
    later = T0 + 60 + rot.short_lived_backoff(1) + 1
    resumed = ctrl._start_lease(acct, later, slot=0)
    assert resumed is not None


def test_finite_budget_circuit_trips_after_three_short_lived_deaths(tmp_path):
    acct = base.make_account(tmp_path, max_starts_per_day=10, max_concurrent=1)
    ctrl, _api, _ = base.make_ctrl(tmp_path, [acct], max_starts=10)
    for i in range(3):
        now = T0 + i * 100
        _start_and_die(ctrl, now)
        if i < 2:
            nxt = ctrl._start_lease(acct, now + 61, slot=0)
            assert nxt is not None
    state = sp.SupplyState.load(tmp_path / "supply-state.json")
    assert sp.short_lived_failures(state, "kaggle", "balsercamps") >= 3
    blocked = ctrl._start_lease(acct, T0 + 400, slot=0)
    assert blocked is None


def test_rotation_budget_reason_treats_zero_starts_cap_as_unlimited():
    cfg = rot.RotationConfig(lead_s=0.0, window_s=3600.0, min_window_s=0.0)
    budget = rot.Budget(max_starts_24h=0, max_hours_24h=100.0, max_hours_7d=100.0)
    usage = rot.Usage(starts_24h=999)
    assert rot.budget_exhausted_reason(usage, budget, cfg) is None


def test_config_registers_unlimited_and_supply_paths():
    with mock.patch.dict(os.environ, {}, clear=True):
        assert config.kaggle_max_starts_per_day() == 0
        assert config.supply_state_file() is None
        assert config.supply_shadow_file() is None
    with mock.patch.dict(
        os.environ,
        {
            "COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY": "25",
            "COLAB_LAB_SUPPLY_STATE_FILE": "/tmp/s.json",
            "COLAB_LAB_SUPPLY_SHADOW_FILE": "/tmp/sh.jsonl",
        },
    ):
        assert config.kaggle_max_starts_per_day() == 25
        assert config.supply_state_file() == Path("/tmp/s.json")
        assert config.supply_shadow_file() == Path("/tmp/sh.jsonl")
    names = {row[0] for row in config.SETTINGS}
    assert {
        "COLAB_LAB_KAGGLE_MAX_STARTS_PER_DAY",
        "COLAB_LAB_SUPPLY_STATE_FILE",
        "COLAB_LAB_SUPPLY_SHADOW_FILE",
    } <= names
