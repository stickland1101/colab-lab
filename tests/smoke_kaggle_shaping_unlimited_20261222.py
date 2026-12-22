#!/usr/bin/env python3
"""Smoke: 真跑一轮 KaggleLeaseController.reconcile（生产账号配置，真实落盘）。

外部 Kaggle API 用离线 FakeApi/FakeIssuer 边界桩（避免触网/读真实 token）；
其余全部真模块：load_accounts / load_lease_config / KaggleLeaseController /
LeaseStore / StartBudget / KernelBuilder / supply_policy 状态路径。
验证：
1. 生产配置加载后 `max_starts_per_day == 0`（不限制）；
2. 调度一轮不设日预算帽（budget_left 为不限哨兵、used 真实计数）；
3. 4h floor shaping 仍生效：冷启动本轮只推 1 台，不整批打满；
4. 租约状态真实落盘。
"""

from __future__ import annotations

import json
import sys
import tempfile
from dataclasses import replace
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "harness"))
sys.path.insert(0, str(HERE))

import kaggle_lease as kl  # noqa: E402
import test_kaggle_lease as base  # noqa: E402

NOW = base.T0


def main() -> int:
    accounts = kl.load_accounts(ROOT / "harness" / "kaggle-accounts.json")
    enabled = [a for a in accounts if a.enabled]
    assert enabled and all(a.max_starts_per_day == 0 for a in enabled), accounts
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        token = tmp / "token-smoke"
        token.write_text("smoke:not-a-real-token\n")
        token.chmod(0o600)
        smoke_accounts = [replace(a, token_file=str(token)) for a in enabled]
        cfg = kl.load_lease_config(
            ROOT / "harness" / "kaggle-accounts.json",
            state_file=str(tmp / "kaggle-lease.json"),
            claim_url="http://127.0.0.1:8790/v1/executor/claim",
            claim_backend="kaggle",
            bootstrap_path=str(ROOT / "kaggle" / "bootstrap.py"),
        )
        assert cfg.max_starts_per_day == 0, cfg.max_starts_per_day
        api = base.FakeApi()
        ctrl = kl.KaggleLeaseController(
            cfg,
            smoke_accounts,
            api=api,
            store=kl.LeaseStore(tmp / "state.json"),
            budget=kl.StartBudget(tmp / "budget.json", cfg.max_starts_per_day),
            claimer=base.FakeIssuer(),
            channel=kl.KernelNonceChannel("env"),
            builder=kl.KernelBuilder(cfg.bootstrap_path, root=tmp / "kernels"),
            session_count=lambda rec: 0,
            now=lambda: NOW,
            sleep=lambda s: None,
            monotonic=lambda: NOW,
        )
        snap = ctrl.reconcile(now=NOW)
        assert snap["started"] == 1, snap.get("started")
        assert len(api.pushed) == 1, len(api.pushed)
        assert ctrl.budget.used("balsercamps", NOW) == 1
        remaining = ctrl.budget.remaining("balsercamps", NOW, 0)
        assert remaining == kl.UNLIMITED_STARTS_REMAINING, remaining
        persisted = json.loads(Path(cfg.state_file).read_text())
        assert persisted.get("leases"), persisted
        print("SMOKE_OK")
        print(
            json.dumps(
                {
                    "module": "harness/kaggle_lease.py",
                    "max_starts_per_day": cfg.max_starts_per_day,
                    "started": snap["started"],
                    "pushed": len(api.pushed),
                    "budget_used": ctrl.budget.used("balsercamps", NOW),
                    "budget_remaining": remaining,
                    "state_file": str(cfg.state_file),
                    "lease_refs": [spec.ref for spec, _ in api.pushed],
                },
                ensure_ascii=False,
                sort_keys=True,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
