#!/usr/bin/env python3
"""合成租约生命周期轨迹：用报告实测的寿命均值标定分段指数模型。

为什么是合成数据
----------------
任务约定的真实 ``~/.local/state/colab-lab/logs/rotation.jsonl`` 在租约上
不可读，仓库里也没有生产 ``executor-events.jsonl``。唯一可用的实测证据是
``reports/rootfix-l2fix3-fast-failover-20261202.md`` 里的 5 条 L5R3 死亡
样本（312/300/8333/5759/11374s，均值 5215.6s）与 ``harness/rotation.py``
的 ``FALLBACK_MEAN_LIFETIME_S``。

所以这里做的是**用实测均值 + 明示假设生成可复现轨迹**，不是伪造生产日志：

* 分段形状（早死高、30m+ 低）是假设；
* 用 5 条样本的均值 5215.6s 标定整体尺度（危害 × scale 后理论均值对齐）；
* 协变量系数 β 与账号脆弱性 σ 是假设（报告数值不可读），报告里列明；
* 生成器输出带 ``synthetic: true`` + ``true_params`` 的 manifest，任何结论
  都必须标注“合成”。

生成器同时提供 ``sample_event_time`` / ``init_failure_prob`` 给回放仿真器
复用同一套“真实世界”参数。
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import hazard as hz  # noqa: E402

# ── 实测证据 ────────────────────────────────────────────────────────────────

#: L5R3 窗口 5 条已确认死亡的 uptime（reports/rootfix-l2fix3-...md §3.1）。
MEASURED_UPTIMES_S: tuple[float, ...] = (312.0, 300.0, 8333.0, 5759.0, 11374.0)
MEASURED_MEAN_S: float = 5215.6  # sum/5 = 26078/5

#: 分段基准形状（每秒危害，未标定）。形状假设：越年轻越危险，30m+ 最稳。
BASE_SHAPE_H0: tuple[float, ...] = (
    1.0 / 600.0,
    1.0 / 1200.0,
    1.0 / 2000.0,
    1.0 / 4000.0,
    1.0 / 9000.0,
)

#: 协变量系数假设（报告数值不可读，采用保守方向）：
#: Idle 高 → 没人用 → 更快被回收；load 高 → 更快死；会话多 → 更黏；
#: 24h 启动多 → 配额/风控压力更高。
ASSUMED_BETAS: tuple[float, ...] = (0.12, 0.10, -0.03, 0.01)

#: 账号脆弱性 u_a ~ N(0, σ²)；σ=0.45 表示好/坏号的风险比约 e^±0.45≈1.57。
ASSUMED_FRAILTY_SIGMA: float = 0.35

#: Initialize（bring-up）失败模型。真实失败率日志不可读，按合成口径：
#: 基准 6%，load、脆弱性、频繁启动会抬高。回放里作为独立指标，不混入
#: 运行时危害。
INIT_FAIL_BASE: float = 0.06
INIT_FAIL_LOAD_BETA: float = 0.35
INIT_FAIL_FRAILTY_BETA: float = 0.60
INIT_FAIL_STARTS_BETA: float = 0.02


def _mean_lifetime_s(params: hz.HazardParams, covariates: Sequence[float] = (0, 0, 0, 0)) -> float:
    """E[T] = ∫0^∞ S(t)dt（η=0 的参考账号）。"""
    return hz.expected_residual_life(params, covariates, 0.0, 0.0)


def _params_at_scale(scale: float, shape: Sequence[float], betas: Sequence[float]) -> hz.HazardParams:
    return hz.HazardParams(
        log_h0=tuple(math.log(x * float(scale)) for x in shape),
        betas=tuple(betas),
        scaler_mean=(0.0, 0.0, 0.0, 0.0),
        scaler_scale=(1.0, 1.0, 1.0, 1.0),
    )


def mean_lifetime_mc(
    params: hz.HazardParams,
    *,
    n: int = 400,
    seed: int = 99,
    frailty_sigma: float = ASSUMED_FRAILTY_SIGMA,
) -> float:
    """按生成分布的协变量/脆弱性蒙特卡洛平均 E[T]（比参考账号更接近边际）。"""
    rng = random.Random(seed)
    total = 0.0
    for _ in range(n):
        idle = 1.0 if rng.random() < 0.28 else 0.0
        load = min(4.0, max(0.02, rng.lognormvariate(math.log(0.55), 0.45)))
        n_sessions = max(0.0, min(16.0, rng.gauss(2.5 + 2.0 * load, 2.0)))
        covariates = (idle, load, n_sessions, 12.0)
        total += hz.expected_residual_life(
            params, covariates, 0.0, rng.gauss(0.0, frailty_sigma)
        )
    return total / max(1, n)


def calibrated_params(
    target_mean_s: float = MEASURED_MEAN_S,
    *,
    shape: Sequence[float] = BASE_SHAPE_H0,
    betas: Sequence[float] = ASSUMED_BETAS,
) -> hz.HazardParams:
    """二分整体尺度，使**生成分布下**的蒙特卡洛均值 ≈ 实测均值。

    注意：由于年龄分段边界固定，整体缩放不是严格线性的（末段指数尾
    ``e^{-cΛ}/c``），所以不能一步除法，必须二分。
    """
    target = float(target_mean_s)
    lo, hi = 1e-4, 50.0
    for _ in range(40):
        mid = math.sqrt(lo * hi)
        if mean_lifetime_mc(_params_at_scale(mid, shape, betas)) > target:
            lo = mid
        else:
            hi = mid
    return _params_at_scale(math.sqrt(lo * hi), shape, betas)


def sample_event_time(
    params: hz.HazardParams,
    covariates: Sequence[float],
    u_a: float,
    rng: random.Random,
) -> float:
    """从分段指数危害采样死亡时间（逆变换；无事件返回 inf）。"""
    target = -math.log(max(1e-12, 1.0 - rng.random()))
    eta = sum(
        b * ((float(x) - m) / s if s > 0 else float(x))
        for b, x, m, s in zip(
            params.betas, covariates, params.scaler_mean, params.scaler_scale
        )
    ) + float(u_a)
    acc = 0.0
    for i in range(hz.N_SEGMENTS):
        lo, hi = hz.segment_bounds(i)
        rate = math.exp(params.log_h0[i] + eta)
        if hi == math.inf:
            return lo + (target - acc) / rate if rate > 0 else math.inf
        span = hi - lo
        gain = rate * span
        if acc + gain >= target:
            return lo + (target - acc) / rate
        acc += gain
    return math.inf


def init_failure_prob(
    covariates: Sequence[float],
    u_a: float,
) -> float:
    """Initialize 失败概率（logistic；合成参数，报告标注为假设）。"""
    idle, load, n_sessions, starts24 = (float(x) for x in covariates)
    logit = (
        math.log(INIT_FAIL_BASE / (1.0 - INIT_FAIL_BASE))
        + INIT_FAIL_LOAD_BETA * load
        + INIT_FAIL_FRAILTY_BETA * float(u_a)
        + INIT_FAIL_STARTS_BETA * starts24
        - 0.01 * min(n_sessions, 12)
    )
    return 1.0 / (1.0 + math.exp(-max(-30.0, min(30.0, logit))))


def true_frailty(
    accounts: int = 9,
    *,
    seed: int = 20261203,
    sigma: float = ASSUMED_FRAILTY_SIGMA,
) -> dict[str, float]:
    rng = random.Random(seed)
    return {
        f"cozzy{1141 + i}": max(-1.5, min(1.5, rng.gauss(0.0, sigma)))
        for i in range(accounts)
    }


def generate_trajectories(
    *,
    seed: int = 20261203,
    days: float = 7.0,
    accounts: int = 9,
    now: float = 1_796_000_000.0,
    target_mean_s: float = MEASURED_MEAN_S,
    frailty: dict[str, float] | None = None,
) -> list[hz.LeaseObservation]:
    """生成连续的时间线轨迹（每账号同一时刻只有一条租约）。"""
    params = calibrated_params(target_mean_s)
    frailty = frailty or true_frailty(accounts, seed=seed)
    rng = random.Random(seed)
    start = float(now) - float(days) * 86400.0
    end = float(now)
    out: list[hz.LeaseObservation] = []
    for account, u_a in frailty.items():
        t = start + rng.uniform(0.0, 7200.0)
        recent_starts: list[float] = []
        while t < end:
            recent_starts = [x for x in recent_starts if t - x < 86400.0]
            starts24 = min(20, len(recent_starts))
            recent_starts.append(t)
            idle = 1.0 if rng.random() < 0.28 else 0.0
            load = min(4.0, max(0.02, rng.lognormvariate(math.log(0.55), 0.45)))
            n_sessions = max(0.0, min(16.0, rng.gauss(2.5 + 2.0 * load, 2.0)))
            covariates = (idle, load, n_sessions, float(starts24))
            death = sample_event_time(params, covariates, u_a, rng)
            # 计划内轮转窗口 4-8h；另有 25% 概率提前 drain（900-3600s）。
            ttl = rng.uniform(4 * 3600.0, 8 * 3600.0)
            planned = ttl if rng.random() > 0.25 else rng.uniform(900.0, 3600.0)
            if death < planned:
                duration, event = death, True
            else:
                duration, event = planned, False
            if duration <= 0 or not math.isfinite(duration):
                duration = 60.0
            out.append(
                hz.LeaseObservation(
                    account=account,
                    duration_s=float(duration),
                    event=bool(event),
                    idle=idle,
                    load=load,
                    n_sessions=n_sessions,
                    starts24=float(starts24),
                    started_at=float(t),
                    backend=f"colab-{chr(ord('a') + list(frailty).index(account))}",
                )
            )
            t += duration + rng.expovariate(1.0 / 1800.0)
    out.sort(key=lambda row: row.started_at)
    return out


def write_trajectories(
    path: str | Path,
    rows: Sequence[hz.LeaseObservation],
    *,
    manifest: dict[str, Any] | None = None,
) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(
                json.dumps(
                    {
                        "synthetic": True,
                        "account": row.account,
                        "backend": row.backend,
                        "started_at": row.started_at,
                        "ended_at": row.started_at + row.duration_s,
                        "duration_s": round(row.duration_s, 3),
                        "status": "lost" if row.event else "stopped",
                        "event": row.event,
                        "idle": row.idle,
                        "load": round(row.load, 4),
                        "n_sessions": round(row.n_sessions, 3),
                        "starts24": row.starts24,
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
    if manifest is not None:
        target.with_suffix(".manifest.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )


def manifest(
    *,
    seed: int,
    days: float,
    accounts: int,
    target_mean_s: float,
    frailty: dict[str, float],
) -> dict[str, Any]:
    return {
        "synthetic": True,
        "source": "tests/fixtures/hazard_synthetic_20261203.jsonl",
        "generator": "harness/hazard_synth.py",
        "provenance": {
            "measured_uptimes_s": list(MEASURED_UPTIMES_S),
            "measured_mean_s": MEASURED_MEAN_S,
            "measured_source": "reports/rootfix-l2fix3-fast-failover-20261202.md §3.1",
            "real_rotation_log_readable": False,
            "real_executor_events_readable": False,
        },
        "assumed": {
            "base_shape_h0_per_s": list(BASE_SHAPE_H0),
            "betas": list(ASSUMED_BETAS),
            "frailty_sigma": ASSUMED_FRAILTY_SIGMA,
            "init_fail_base": INIT_FAIL_BASE,
            "init_fail_load_beta": INIT_FAIL_LOAD_BETA,
            "init_fail_frailty_beta": INIT_FAIL_FRAILTY_BETA,
            "init_fail_starts_beta": INIT_FAIL_STARTS_BETA,
        },
        "generation": {
            "seed": seed,
            "days": days,
            "accounts": accounts,
            "now": 1_796_000_000.0,
            "target_mean_s": target_mean_s,
        },
        "true_frailty": {k: round(v, 6) for k, v in sorted(frailty.items())},
        "true_params": calibrated_params(target_mean_s).to_dict(),
        "theoretical_mean_s": round(mean_lifetime_mc(calibrated_params(target_mean_s)), 1),
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out",
        default="tests/fixtures/hazard_synthetic_20261203.jsonl",
        help="输出 JSONL 路径",
    )
    parser.add_argument("--seed", type=int, default=20261203)
    parser.add_argument("--days", type=float, default=7.0)
    parser.add_argument("--accounts", type=int, default=9)
    parser.add_argument("--mean", type=float, default=MEASURED_MEAN_S)
    args = parser.parse_args(argv)
    frailty = true_frailty(args.accounts, seed=args.seed)
    rows = generate_trajectories(
        seed=args.seed,
        days=args.days,
        accounts=args.accounts,
        target_mean_s=args.mean,
        frailty=frailty,
    )
    write_trajectories(
        args.out,
        rows,
        manifest=manifest(
            seed=args.seed,
            days=args.days,
            accounts=args.accounts,
            target_mean_s=args.mean,
            frailty=frailty,
        ),
    )
    print(f"wrote {len(rows)} synthetic observations to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())