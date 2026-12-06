#!/usr/bin/env python3
"""SNT-2 合成回收测试数据生成器：已知分段危害真值 → 区间删失租约记录。"""
from __future__ import annotations

import argparse
import json
import math
import random
from pathlib import Path
from typing import Any

# 真值：colab 每分钟 cause-specific hazard（9 段）
H_CAP = (0.050, 0.030, 0.020, 0.012, 0.008, 0.005, 0.004, 0.003, 0.002)
H_REC = (0.010, 0.012, 0.010, 0.008, 0.005, 0.003, 0.002, 0.0015, 0.001)
BETA_BUSY = math.log(2.0)
BETA_STARTS24 = 0.02
BETA_LOAD = 0.30
EDGES = (2.0, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 240.0, 720.0)
PROBE_CADENCE_MIN = 2.0
N_ACCOUNTS = 8


def _seg_bounds(i: int) -> tuple[float, float]:
    lo = 0.0 if i == 0 else EDGES[i - 1]
    return lo, EDGES[i]


def _sample_death(rng: random.Random, lam: float) -> tuple[float, str]:
    """按分段指数 + 竞争风险抽死亡时间与死因。"""
    u = rng.random()
    target = -math.log(u) / lam
    cum = 0.0
    for s in range(len(EDGES)):
        lo, hi = _seg_bounds(s)
        seg_len = hi - lo if s < len(EDGES) - 1 else 480.0
        h_tot = H_CAP[s] + H_REC[s]
        seg_haz = h_tot * seg_len
        if cum + seg_haz >= target or s == len(EDGES) - 1:
            t = lo + (target - cum) / h_tot
            cause = "platform_cap" if rng.random() < H_CAP[s] / h_tot else "recycled_1006"
            return t, cause
        cum += seg_haz
    return EDGES[-1] + (target - cum) / (H_CAP[-1] + H_REC[-1]), "recycled_1006"


def generate_records(*, seed: int = 20261204, n: int = 600, provider: str = "colab") -> list[dict[str, Any]]:
    rng = random.Random(seed)
    base = 1_796_000_000.0
    rows: list[dict[str, Any]] = []
    for i in range(n):
        account = f"acct-{rng.randrange(N_ACCOUNTS)}"
        busy = 1.0 if rng.random() < 0.5 else 0.0
        starts24 = float(rng.randrange(0, 21))
        load = rng.random()
        eta = BETA_BUSY * busy + BETA_STARTS24 * starts24 + BETA_LOAD * load
        lam = math.exp(eta)
        t_death, cause = _sample_death(rng, lam)
        t_allocate = base - 86400.0
        # 独立随机删失：先抽删失时刻 C（与死亡时间独立），C < t_death 则删失于 C，否则死亡
        C = rng.uniform(0.5, 720.0)
        if rng.random() < 0.5 and C < t_death:
            rows.append(_row(i, provider, account, t_allocate, base - 86400.0 + C * 60.0, None, "", busy, starts24, load))
        else:
            L = math.floor(t_death / PROBE_CADENCE_MIN) * PROBE_CADENCE_MIN
            R = L + PROBE_CADENCE_MIN
            rows.append(_row(i, provider, account, t_allocate, base - 86400.0 + L * 60.0, base - 86400.0 + R * 60.0, cause, busy, starts24, load))
    return rows


def _row(i: int, provider: str, account: str, t_alloc: float, last_alive: float | None, first_dead: float | None,
         cause: str, busy: float, starts24: float, load: float) -> dict[str, Any]:
    return {
        "lease_id": f"synthetic-{i}", "provider": provider, "account": account,
        "t_allocate": t_alloc, "t_register": t_alloc + 5.0,
        "last_alive_probe": last_alive, "first_dead_probe": first_dead,
        "death_cause": cause, "state_timeline": [], "starts_24h_at_alloc": starts24,
        "quota_tier": "synthetic", "successor": None, "sessions": [{"x": 1}] if busy else [],
        "busy": busy, "load": load,
    }


def truth() -> dict[str, Any]:
    return {"h_platform_cap": list(H_CAP), "h_recycled_1006": list(H_REC),
            "beta_busy": BETA_BUSY, "beta_starts24": BETA_STARTS24, "beta_load": BETA_LOAD}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True)
    parser.add_argument("--truth-out", default="")
    parser.add_argument("--seed", type=int, default=20261204)
    parser.add_argument("--n", type=int, default=600)
    args = parser.parse_args(argv)
    target = Path(args.out)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as fh:
        for row in generate_records(seed=args.seed, n=args.n):
            fh.write(json.dumps(row) + "\n")
    if args.truth_out:
        Path(args.truth_out).write_text(json.dumps(truth(), indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
