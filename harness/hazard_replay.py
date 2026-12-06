#!/usr/bin/env python3
"""离散事件回放仿真器：现行启发式 vs 派发打分反转。

目的
----
在**不碰线上控制面**的前提下，比较两种派发策略的三项指标：

1. 每启动有用会话小时（useful session-hours / start）；
2. Initialize 失败率（从未 READY 的启动 / 启动次数）；
3. 预算燃烧（starts 与 runtime-hours 相对 24h 预算的比例）。

“现行启发式”= ``rotation.pick_account()`` 的排序：先 backoff 档位，再
starts 配额压力，再连续失败、last_used、slug。它本质是“避坑 + 轮转”，
不看租约还能活多久。

“派发打分反转”= 用危害模型给出的 ``p_survive(15m)`` 取代启发式的主排序：
越可能活过 15 分钟的账号越先派发（把“最近最少使用/失败次数”的分数方向
反转成“预测存活概率”）。另保留 ``hazard_last_control``（反向：越脆弱越
先派）作为方向对照，证明不是随便换个排序都会变好。

仿真世界（真实死亡时间）由 ``hazard_synth`` 的标定参数生成；估计器只看
**仿真开始之前**的 7d 轨迹（``HazardModel``）。这是离策略评估的骨架，
不是生产预测；所有数字都标注为合成。
"""

from __future__ import annotations

import argparse
import math
import random
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import hazard as hz  # noqa: E402
import hazard_synth as synth  # noqa: E402

POLICIES = ("heuristic", "hazard_score", "hazard_last_control")
POLICY_LABELS = {
    "heuristic": "现行启发式（rotation.pick_account）",
    "hazard_score": "派发打分反转（p_survive(15m) 优先）",
    "hazard_last_control": "反向对照（最脆弱优先）",
}


@dataclass(frozen=True)
class ReplayConfig:
    horizon_s: float = 24 * 3600.0
    tick_s: float = 15.0
    target_runtimes: int = 3
    ttl_s: float = 6 * 3600.0
    bringup_min_s: float = 60.0
    bringup_max_s: float = 120.0
    min_interval_s: float = 30.0
    init_backoff_s: float = 900.0
    death_backoff_s: float = 120.0
    max_starts_24h: int = 12
    max_hours_24h: float = 12.0
    max_sessions_per_runtime: int = 5
    session_rate_per_hour: float = 60.0
    session_mean_s: float = 900.0
    session_min_s: float = 60.0
    session_max_s: float = 4 * 3600.0
    session_patience_s: float = 180.0

    def as_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


@dataclass
class AccountState:
    slug: str
    u_a: float
    backoff_until: float = 0.0
    death_backoff_until: float = 0.0
    consecutive_failures: int = 0
    backoff_failures: int = 0
    last_used: float | None = None
    starts_24h: int = 0
    hours_24h: float = 0.0
    holding: bool = False

    @property
    def starts_pressure(self) -> float:
        return self.starts_24h / 12.0

    def eligible(self, now: float, cfg: ReplayConfig) -> bool:
        if self.holding:
            return False
        if self.backoff_until > now or self.death_backoff_until > now:
            return False
        if self.last_used is not None and now - self.last_used < cfg.min_interval_s:
            return False
        if self.starts_24h >= cfg.max_starts_24h:
            return False
        if self.hours_24h >= cfg.max_hours_24h:
            return False
        return True


@dataclass
class Runtime:
    account: str
    started: float
    ready_at: float | None
    end_at: float
    init_failed: bool
    event: bool
    sessions: list["Session"] = field(default_factory=list)


@dataclass
class Session:
    arrive: float
    duration_s: float
    start: float | None = None
    end: float | None = None
    account: str = ""
    lost: bool = False
    abandoned: bool = False
    credited: bool = False


@dataclass
class ReplayMetrics:
    policy: str
    seed: int
    starts: int = 0
    ready_starts: int = 0
    init_failures: int = 0
    useful_session_s: float = 0.0
    lost_session_s: float = 0.0
    served_sessions: int = 0
    abandoned_sessions: int = 0
    completed_sessions: int = 0
    starts_used: int = 0
    hours_used: float = 0.0
    starts_cap: int = 0
    hours_cap: float = 0.0
    ready_tick_sum: int = 0
    ticks: int = 0
    outage_ticks: int = 0
    budget_blocked_ticks: int = 0
    max_queue: int = 0

    @property
    def init_fail_rate(self) -> float:
        return self.init_failures / self.starts if self.starts else 0.0

    @property
    def useful_hours_per_start(self) -> float:
        return (self.useful_session_s / 3600.0) / self.starts if self.starts else 0.0

    @property
    def useful_hours_per_ready_start(self) -> float:
        return (
            (self.useful_session_s / 3600.0) / self.ready_starts
            if self.ready_starts
            else 0.0
        )

    @property
    def starts_burn(self) -> float:
        return self.starts_used / self.starts_cap if self.starts_cap else 0.0

    @property
    def hours_burn(self) -> float:
        return self.hours_used / self.hours_cap if self.hours_cap else 0.0

    @property
    def avg_ready(self) -> float:
        return self.ready_tick_sum / self.ticks if self.ticks else 0.0

    @property
    def outage_ratio(self) -> float:
        return self.outage_ticks / self.ticks if self.ticks else 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "policy": self.policy,
            "label": POLICY_LABELS.get(self.policy, self.policy),
            "seed": self.seed,
            "starts": self.starts,
            "ready_starts": self.ready_starts,
            "init_failures": self.init_failures,
            "init_fail_rate": round(self.init_fail_rate, 6),
            "useful_session_hours": round(self.useful_session_s / 3600.0, 3),
            "useful_hours_per_start": round(self.useful_hours_per_start, 4),
            "useful_hours_per_ready_start": round(self.useful_hours_per_ready_start, 4),
            "lost_session_hours": round(self.lost_session_s / 3600.0, 3),
            "served_sessions": self.served_sessions,
            "completed_sessions": self.completed_sessions,
            "abandoned_sessions": self.abandoned_sessions,
            "starts_used": self.starts_used,
            "starts_cap": self.starts_cap,
            "starts_burn": round(self.starts_burn, 6),
            "hours_used": round(self.hours_used, 3),
            "hours_cap": round(self.hours_cap, 3),
            "hours_burn": round(self.hours_burn, 6),
            "avg_ready": round(self.avg_ready, 4),
            "outage_ratio": round(self.outage_ratio, 6),
            "budget_blocked_ticks": self.budget_blocked_ticks,
            "max_queue": self.max_queue,
        }


@dataclass
class ReplayResult:
    metrics: ReplayMetrics
    samples: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        out = self.metrics.as_dict()
        out["samples"] = self.samples[-6:]
        return out

# ── 仿真器 ──────────────────────────────────────────────────────────────────


class ReplaySimulator:
    """单策略、单随机种子的离散事件回放（tick=15s，确定性）。"""

    def __init__(
        self,
        *,
        policy: str,
        cfg: ReplayConfig,
        true_params: hz.HazardParams,
        estimator: hz.HazardModel,
        frailty: dict[str, float],
        seed: int,
    ) -> None:
        if policy not in POLICIES:
            raise ValueError(f"未知策略：{policy}")
        self.policy = policy
        self.cfg = cfg
        self.true_params = true_params
        self.estimator = estimator
        self.accounts = {
            slug: AccountState(slug=slug, u_a=float(u))
            for slug, u in sorted(frailty.items())
        }
        self.seed = int(seed)
        self.rng = random.Random(self.seed)
        self.demand_rng = random.Random(self.seed * 1000 + 7)
        self.metrics = ReplayMetrics(
            policy=policy,
            seed=self.seed,
            starts_cap=len(self.accounts) * cfg.max_starts_24h,
            hours_cap=len(self.accounts) * cfg.max_hours_24h,
        )
        self.runtimes: list[Runtime] = []
        self.sessions: list[Session] = []
        self.waiting: list[Session] = []
        self._arrivals = self._make_arrivals()
        self._arrival_idx = 0

    # —— 需求 ——

    def _make_arrivals(self) -> list[Session]:
        out: list[Session] = []
        t = self.demand_rng.expovariate(self.cfg.session_rate_per_hour / 3600.0)
        while t < self.cfg.horizon_s:
            duration = self.demand_rng.expovariate(1.0 / self.cfg.session_mean_s)
            duration = min(
                self.cfg.session_max_s, max(self.cfg.session_min_s, duration)
            )
            out.append(Session(arrive=t, duration_s=duration))
            t += self.demand_rng.expovariate(self.cfg.session_rate_per_hour / 3600.0)
        return out

    # —— 启动 ——

    def _covariates(self, acc: AccountState) -> tuple[float, float, float, float]:
        idle = 1.0 if self.rng.random() < 0.28 else 0.0
        load = min(4.0, max(0.02, self.rng.lognormvariate(math.log(0.55), 0.45)))
        n_sessions = max(0.0, min(16.0, self.rng.gauss(2.5 + 2.0 * load, 2.0)))
        return (idle, load, n_sessions, float(acc.starts_24h))

    def _score(self, acc: AccountState, covariates: Sequence[float]) -> float:
        prediction = self.estimator.predict(
            covariates, account=acc.slug, horizons=(900,)
        )
        return float(prediction.p_survive.get(900, 0.0))

    def _choose(self, now: float) -> tuple[AccountState | None, tuple[float, float, float, float]]:
        eligible = [a for a in self.accounts.values() if a.eligible(now, self.cfg)]
        if not eligible:
            return None, (0.0, 0.0, 0.0, 0.0)
        scored = [(a, self._covariates(a)) for a in eligible]
        if self.policy == "heuristic":
            # 与 rotation.pick_account 同款排序（见 harness/rotation.py）。
            key = lambda pair: (  # noqa: E731
                pair[0].backoff_failures,
                pair[0].starts_pressure,
                pair[0].consecutive_failures,
                pair[0].last_used or 0.0,
                pair[0].slug,
            )
            scored.sort(key=key)
            return scored[0]
        if self.policy == "hazard_score":
            # 派发打分反转：存活概率优先（越大越先派）。
            scored.sort(
                key=lambda pair: (
                    -self._score(pair[0], pair[1]),
                    pair[0].backoff_failures,
                    pair[0].starts_pressure,
                    pair[0].last_used or 0.0,
                    pair[0].slug,
                )
            )
            return scored[0]
        # 反向对照：最脆弱优先。
        scored.sort(
            key=lambda pair: (
                self._score(pair[0], pair[1]),
                pair[0].backoff_failures,
                pair[0].starts_pressure,
                pair[0].last_used or 0.0,
                pair[0].slug,
            )
        )
        return scored[0]

    def _start(self, now: float) -> bool:
        acc, covariates = self._choose(now)
        if acc is None:
            return False
        acc.holding = True
        acc.starts_24h += 1
        acc.last_used = now
        self.metrics.starts += 1
        self.metrics.starts_used += 1

        fail = self.rng.random() < synth.init_failure_prob(covariates, acc.u_a)
        bringup = self.rng.uniform(self.cfg.bringup_min_s, self.cfg.bringup_max_s)
        ready_at = None if fail else now + bringup
        if fail:
            end_at = now + bringup
            event = False
        else:
            death = synth.sample_event_time(
                self.true_params, covariates, acc.u_a, self.rng
            )
            ttl_end = now + self.cfg.ttl_s
            death_at = now + death
            event = death_at < ttl_end
            end_at = min(death_at, ttl_end)
        if end_at <= (ready_at if ready_at is not None else end_at):
            # 启动过程中就死了：从未 READY，按 Initialize 失败计。
            fail = True
            ready_at = None
        self.runtimes.append(
            Runtime(
                account=acc.slug,
                started=now,
                ready_at=ready_at,
                end_at=end_at,
                init_failed=fail,
                event=event and not fail,
            )
        )
        return True

    # —— 事件推进 ——

    def _end_runtime(self, rt: Runtime, now: float) -> None:
        # ``now`` 可能早于 ``rt.end_at``（仿真 horizon 截断）。
        stop = min(float(now), float(rt.end_at))
        acc = self.accounts[rt.account]
        acc.holding = False
        acc.hours_24h += max(0.0, stop - rt.started) / 3600.0
        if rt.init_failed or rt.ready_at is None:
            self.metrics.init_failures += 1
            acc.consecutive_failures += 1
            acc.backoff_failures += 1
            acc.backoff_until = max(acc.backoff_until, stop + self.cfg.init_backoff_s)
        else:
            self.metrics.ready_starts += 1
            acc.consecutive_failures = 0
            acc.backoff_failures = 0
            if rt.event:
                acc.death_backoff_until = max(
                    acc.death_backoff_until, stop + self.cfg.death_backoff_s
                )
        for session in rt.sessions:
            self._credit(session, stop)
        rt.sessions.clear()

    def _credit(self, session: Session, until: float) -> None:
        """把会话已服务时长记账一次（可被 runtime 死亡/仿真结束截断）。"""
        if session.credited or session.start is None:
            return
        target = session.end if session.end is not None else until
        cut = min(float(until), float(target))
        useful = max(0.0, cut - session.start)
        self.metrics.useful_session_s += useful
        if session.end is not None and cut < session.end:
            session.lost = True
            self.metrics.lost_session_s += max(0.0, session.end - cut)
        else:
            self.metrics.completed_sessions += 1
        session.credited = True

    def _finish_sessions(self, now: float) -> None:
        for rt in self.runtimes:
            keep: list[Session] = []
            for session in rt.sessions:
                if session.end is not None and session.end <= now:
                    self._credit(session, session.end)
                else:
                    keep.append(session)
            rt.sessions = keep

    def _assign_sessions(self, now: float) -> None:
        for rt in self.runtimes:
            if rt.ready_at is None or rt.ready_at > now or rt.end_at <= now:
                continue
            free = self.cfg.max_sessions_per_runtime - len(rt.sessions)
            while free > 0 and self.waiting:
                session = self.waiting[0]
                if now - session.arrive > self.cfg.session_patience_s:
                    self.waiting.pop(0)
                    session.abandoned = True
                    self.metrics.abandoned_sessions += 1
                    continue
                self.waiting.pop(0)
                session.start = now
                session.end = now + session.duration_s
                session.account = rt.account
                rt.sessions.append(session)
                self.metrics.served_sessions += 1
                free -= 1

    def _advance(self, now: float) -> None:
        # 1) 结束到期的 runtime（死亡 / TTL / init 失败）。
        alive: list[Runtime] = []
        for rt in self.runtimes:
            if rt.end_at <= now:
                self._end_runtime(rt, now)
            else:
                alive.append(rt)
        self.runtimes = alive
        # 2) 会话完成。
        self._finish_sessions(now)
        # 3) 新会话入队。
        while (
            self._arrival_idx < len(self._arrivals)
            and self._arrivals[self._arrival_idx].arrive <= now
        ):
            self.waiting.append(self._arrivals[self._arrival_idx])
            self._arrival_idx += 1
        # 4) 超时未服务的会话放弃。
        keep: list[Session] = []
        for session in self.waiting:
            if now - session.arrive > self.cfg.session_patience_s:
                session.abandoned = True
                self.metrics.abandoned_sessions += 1
            else:
                keep.append(session)
        self.waiting = keep
        # 5) 给 READY runtime 分配会话。
        self._assign_sessions(now)
        self.metrics.max_queue = max(self.metrics.max_queue, len(self.waiting))
        # 6) 补足目标常驻数（STARTING 也算，避免重复超发）。
        inflight = len(self.runtimes)
        blocked = False
        while inflight < self.cfg.target_runtimes:
            if not self._start(now):
                blocked = True
                break
            inflight += 1
        if blocked:
            self.metrics.budget_blocked_ticks += 1
        ready = sum(
            1
            for rt in self.runtimes
            if rt.ready_at is not None and rt.ready_at <= now and rt.end_at > now
        )
        self.metrics.ready_tick_sum += ready
        self.metrics.ticks += 1
        if ready == 0:
            self.metrics.outage_ticks += 1

    def run(self) -> ReplayResult:
        now = 0.0
        while now < self.cfg.horizon_s:
            self._advance(now)
            now += self.cfg.tick_s
        # 收尾：仍在运行的租约按 horizon 截断，记账/会话只算一次。
        for rt in list(self.runtimes):
            self._end_runtime(rt, self.cfg.horizon_s)
        self.runtimes.clear()
        self.metrics.hours_used = sum(a.hours_24h for a in self.accounts.values())
        return ReplayResult(metrics=self.metrics, samples=_sample_rows(self))


def _sample_rows(sim: ReplaySimulator) -> list[dict[str, Any]]:
    rows = []
    for slug, acc in sorted(sim.accounts.items()):
        rows.append(
            {
                "account": slug,
                "u_a_true": round(acc.u_a, 4),
                "u_a_hat": round(sim.estimator.u_for(slug), 4),
                "starts": acc.starts_24h,
                "hours": round(acc.hours_24h, 3),
                "backoff_failures": acc.backoff_failures,
            }
        )
    return rows


def run_once(
    *,
    policy: str,
    seed: int,
    cfg: ReplayConfig,
    true_params: hz.HazardParams,
    estimator: hz.HazardModel,
    frailty: dict[str, float],
) -> ReplayResult:
    return ReplaySimulator(
        policy=policy,
        cfg=cfg,
        true_params=true_params,
        estimator=estimator,
        frailty=frailty,
        seed=seed,
    ).run()


def run_matrix(
    *,
    seeds: Sequence[int],
    cfg: ReplayConfig | None = None,
    true_params: hz.HazardParams | None = None,
    estimator: hz.HazardModel,
    frailty: dict[str, float],
) -> dict[str, Any]:
    """对每个种子跑三种策略，返回逐次结果与按策略聚合的均值。"""
    cfg = cfg or ReplayConfig()
    true_params = true_params or synth.calibrated_params()
    runs: list[dict[str, Any]] = []
    for seed in seeds:
        for policy in POLICIES:
            result = run_once(
                policy=policy,
                seed=int(seed),
                cfg=cfg,
                true_params=true_params,
                estimator=estimator,
                frailty=frailty,
            )
            runs.append(result.as_dict())
    aggregate: dict[str, dict[str, float]] = {}
    for policy in POLICIES:
        rows = [r for r in runs if r["policy"] == policy]
        aggregate[policy] = {
            key: sum(float(r[key]) for r in rows) / len(rows)
            for key in (
                "init_fail_rate",
                "useful_hours_per_start",
                "useful_hours_per_ready_start",
                "starts_burn",
                "hours_burn",
                "lost_session_hours",
                "abandoned_sessions",
                "avg_ready",
                "outage_ratio",
                "starts",
            )
        }
        aggregate[policy]["seeds"] = len(rows)
    return {"config": cfg.as_dict(), "aggregate": aggregate, "runs": runs}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seeds", type=int, default=20)
    parser.add_argument("--json", default="")
    args = parser.parse_args(argv)
    rows = synth.generate_trajectories(seed=20261203, days=7.0, accounts=9)
    main_rows, prior_rows = hz.split_windows(rows, now=1_796_000_000.0)
    model = hz.fit_model(main_rows, prior_rows)
    matrix = run_matrix(
        seeds=range(1, args.seeds + 1),
        estimator=model,
        frailty=synth.true_frailty(9, seed=20261203),
    )
    text = json.dumps(matrix, ensure_ascii=False, indent=2)
    if args.json:
        Path(args.json).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
