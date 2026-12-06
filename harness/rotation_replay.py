#!/usr/bin/env python3
"""离线回放：把一段租约生命周期事件喂给真实的 ``rotation.plan()``。

ROOTFIX-L2FIX3 的验收要求“用 L5R3 窗口（02:12–03:20Z）回放新逻辑，报告
``serviceable>=3`` 占比与补位时延”，但本机没有生产 ``executor-events.jsonl``
与 rotation 日志。这里提供一个**可复现的离线回放器**：

* 输入是 L5R3 验收报告里能读到的事件（死亡账号、寿命、时间点）；
* 每个 tick 用真实的 ``rotation.plan()`` 决策（不是另写一套规则）；
* 执行器用确定性模型模拟：allocate → STARTING(ready_delay) → ACTIVE；
  死亡按事件注入；Unassign/Promote/Stop 与控制器语义一致；
* 输出每个 tick 的 serviceable、``>=floor`` 占比、死亡→恢复时延。

这不是“伪造生产数据”：``L5R3_WINDOW`` 里每条事件都标注了来源时间点，
报告会明确写出它是**重建窗口**；真实日志一旦可用，换成同样的 events 列表
即可复算。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable

from . import rotation as rot


# ── 证据窗口 ────────────────────────────────────────────────────────────────


def _ts(text: str) -> float:
    """``2026-12-02T02:12:00Z`` → epoch 秒。"""
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc
    ).timestamp()


#: L5R3 验收窗口（报告里的 02:12–03:20Z）。
L5R3_START = _ts("2026-12-02T02:12:00Z")
L5R3_END = _ts("2026-12-02T03:20:00Z")
#: 采样间隔（验收报告：101 × 15s 样本）。
L5R3_TICK_S = 15.0

#: L5R3 证据里的运行时寿命（秒）。来源：executor-events 的 uptime_s。
L5R3_UPTIMES_S = (312.0, 300.0, 8333.0, 5759.0, 11374.0)

#: 重建的死亡时间线。``uptime_s`` 用来反推 created（只用于报告，不参与决策）。
#: 账号映射：colab-c=cozzy1147, colab-d=cozzy1148, colab-e=cozzy1149,
#: colab-f=cozzy1178（与 tests/rotation 的自动映射一致）。
L5R3_DEATHS: tuple[dict[str, Any], ...] = (
    # successor_failed #1 / #2（02:28:21 / 02:43:31）
    {"at": _ts("2026-12-02T02:28:21Z"), "account": "cozzy1147", "backend": "colab-c", "uptime_s": 312.0, "role": rot.ROLE_WARM},
    {"at": _ts("2026-12-02T02:43:31Z"), "account": "cozzy1147", "backend": "colab-c", "uptime_s": 300.0, "role": rot.ROLE_WARM},
    # 912s 补位延迟的起点：02:47:37 死亡，旧逻辑 03:02:37 才 CreateLease
    {"at": _ts("2026-12-02T02:47:37Z"), "account": "cozzy1148", "backend": "colab-d", "uptime_s": 8333.0, "role": rot.ROLE_ACTIVE},
    # 02:48:12 的 successor_failed（距上一次仅 281s，被 02:47:41 清窗重置）
    {"at": _ts("2026-12-02T02:48:12Z"), "account": "cozzy1149", "backend": "colab-e", "uptime_s": 5759.0, "role": rot.ROLE_POOL},
    # 03:03:39 的 successor_failed
    {"at": _ts("2026-12-02T03:03:39Z"), "account": "cozzy1178", "backend": "colab-f", "uptime_s": 11374.0, "role": rot.ROLE_WARM},
)

L5R3_ACCOUNTS: tuple[tuple[str, str], ...] = (
    ("primary", "colab-a"),
    ("cozzy1141", "colab-b"),
    ("cozzy1147", "colab-c"),
    ("cozzy1148", "colab-d"),
    ("cozzy1149", "colab-e"),
    ("cozzy1178", "colab-f"),
)


# ── 回放器 ──────────────────────────────────────────────────────────────────


@dataclass
class ReplayLease:
    id: str
    account: str
    name: str
    status: str
    role: str
    created: float
    started: float | None
    expires_at: float | None
    finished: float | None = None
    unassigned: bool = False
    draining: bool = False
    draining_since: float | None = None
    death_confirmed: bool = False

    def view(self) -> rot.LeaseView:
        return rot.LeaseView(
            id=self.id,
            account=self.account,
            name=self.name,
            status=self.status,
            role=self.role,
            created=self.created,
            started=self.started,
            expires_at=self.expires_at,
            draining=self.draining,
            draining_since=self.draining_since,
            finished=self.finished,
            unassigned=self.unassigned,
            death_confirmed=self.death_confirmed,
        )


@dataclass
class ReplayAccount:
    slug: str
    backend: str
    budget: rot.Budget
    starts_24h: int = 0
    last_used: float | None = None


@dataclass
class ReplayResult:
    ticks: int
    serviceable_ticks: int
    floor: int
    #: 报告口径的目标可服务条数（默认 = floor）。L2FIX4 的验收口径固定是
    #: ``serviceable>=3``，即使为了 buffer 把 min_serving/floor 调高了也一样。
    target: int
    ratio: float
    min_serviceable: int
    max_serviceable: int
    successor_latencies_s: list[float] = field(default_factory=list)
    avg_successor_latency_s: float | None = None
    p95_successor_latency_s: float | None = None
    deaths_seen: int = 0
    deaths_unmatched: int = 0
    creates: int = 0
    unassigns: int = 0
    samples: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        out = {k: v for k, v in self.__dict__.items() if k != "samples"}
        out["samples"] = self.samples[-8:]
        return out


def _default_accounts() -> list[ReplayAccount]:
    return [
        ReplayAccount(
            slug=slug,
            backend=backend,
            budget=rot.Budget(max_hours_24h=24.0, max_hours_7d=168.0, max_starts_24h=8),
        )
        for slug, backend in L5R3_ACCOUNTS
    ]


def _initial_leases(start: float, residents: int = 3) -> list[ReplayLease]:
    """窗口开始时按 ``residents`` 条可服务租约起步（active + warm + pool…）。

    ``min_serving=3`` 的稳态就是 3：容量补到下限即停。用 3 条起步才能
    重现“任何一条死掉都低于下限”的真实压力；多给 buffer 会高估新逻辑
    （那需要更高的 starts 预算，24h 容量数学不允许）。

    ROOTFIX-L2FIX4 的预算动态调配把这个前提改掉了：N=6 时推导出
    12 starts/账号/天，足够养 **4 条**常驻（4/1.4488×24÷6 = 11.05），
    所以 ``residents=floor+1`` 是**预算允许**的对照场景。
    """
    roles = [rot.ROLE_ACTIVE, rot.ROLE_WARM, *([rot.ROLE_POOL] * 16)]
    leases: list[ReplayLease] = []
    count = max(1, min(int(residents), len(L5R3_ACCOUNTS)))
    for i, (slug, backend) in enumerate(L5R3_ACCOUNTS[:count]):
        leases.append(
            ReplayLease(
                id=f"seed-{i}",
                account=slug,
                name=backend,
                status=rot.ACTIVE,
                role=roles[min(i, len(roles) - 1)],
                created=start - 1800.0,
                started=start - 1800.0,
                expires_at=start + 6 * 3600.0,
            )
        )
    return leases


class _Runner:
    def __init__(
        self,
        *,
        start: float,
        end: float,
        cfg: rot.RotationConfig,
        ready_delay_s: float,
        tick_s: float,
        accounts: list[ReplayAccount],
        deaths: Iterable[dict[str, Any]],
        residents: int = 3,
        target: int | None = None,
    ) -> None:
        self.start = start
        self.end = end
        self.cfg = cfg
        self.ready_delay_s = ready_delay_s
        self.tick_s = tick_s
        self.accounts = accounts
        self.deaths = sorted((dict(d) for d in deaths), key=lambda d: d["at"])
        self.death_idx = 0
        self.leases = _initial_leases(start, residents)
        self._next_id = 0
        floor = rot.effective_min_serving(cfg, len(accounts))
        self.target = int(floor if target is None else target)
        self.result = ReplayResult(
            ticks=0,
            serviceable_ticks=0,
            floor=floor,
            target=self.target,
            ratio=0.0,
            min_serviceable=10**9,
            max_serviceable=0,
        )
        self._pending_recovery: list[tuple[float, str]] = []

    # —— 视图 ——
    def _account_views(self, now: float) -> list[rot.AccountView]:
        return [
            rot.AccountView(
                slug=a.slug,
                backend=a.backend,
                enabled=True,
                last_used=a.last_used,
                usage=rot.Usage(starts_24h=a.starts_24h),
                budget=a.budget,
            )
            for a in self.accounts
        ]

    def _serviceable(self) -> int:
        return len(
            rot.serviceable_leases(
                [lease.view() for lease in self.leases],
            )
        )

    def _account(self, slug: str) -> ReplayAccount:
        for acc in self.accounts:
            if acc.slug == slug:
                return acc
        raise KeyError(slug)

    def _find_lease(self, account: str, role: str | None = None) -> ReplayLease | None:
        for lease in self.leases:
            if lease.account == account and lease.status in rot.HOLDING_STATUSES:
                return lease
        # 重建时间线里账号角色不总是已知（证据只给了 uptime/时间点）：
        # 账号上当前没有租约时，按事件标注的 role 退而求其次杀“当前同类租约”。
        if role:
            for lease in self.leases:
                if lease.role == role and lease.status in rot.HOLDING_STATUSES:
                    return lease
        for lease in self.leases:
            if lease.status in rot.HOLDING_STATUSES:
                return lease
        return None

    # —— 事件 ——
    def _apply_deaths(self, now: float) -> None:
        while self.death_idx < len(self.deaths) and self.deaths[self.death_idx]["at"] <= now:
            event = self.deaths[self.death_idx]
            self.death_idx += 1
            lease = self._find_lease(str(event["account"]), event.get("role"))
            self.result.deaths_seen += 1
            if lease is None:
                self.result.deaths_unmatched += 1
                continue
            lease.status = rot.LOST
            lease.finished = float(event["at"])
            lease.death_confirmed = True
            lease.role = lease.role or rot.ROLE_ACTIVE
            self._pending_recovery.append((float(event["at"]), lease.id))

    def _complete_starting(self, now: float) -> None:
        for lease in self.leases:
            if lease.status != rot.STARTING:
                continue
            ready_at = float(lease.started or lease.created) + self.ready_delay_s
            if now >= ready_at:
                lease.status = rot.ACTIVE
                lease.started = ready_at
                lease.expires_at = ready_at + self.cfg.window_s

    def _expire(self, now: float) -> None:
        for lease in self.leases:
            if lease.status == rot.ACTIVE and lease.expires_at is not None and lease.expires_at <= now:
                lease.status = rot.STOPPED
                lease.finished = float(lease.expires_at)

    def _execute(self, now: float, action: rot.Action) -> None:
        if isinstance(action, rot.CreateLease):
            acc = self._account(action.account)
            acc.starts_24h += 1
            acc.last_used = now
            self._next_id += 1
            lease = ReplayLease(
                id=f"r-{self._next_id}",
                account=action.account,
                name=action.backend,
                status=rot.STARTING,
                role=action.role,
                created=now,
                started=now,
                expires_at=now + float(action.ttl_s),
            )
            self.leases.append(lease)
            self.result.creates += 1
        elif isinstance(action, rot.UnassignLease):
            for lease in self.leases:
                if lease.id == action.lease_id:
                    lease.unassigned = True
                    self.result.unassigns += 1
        elif isinstance(action, rot.Promote):
            for lease in self.leases:
                if lease.id == action.lease_id:
                    lease.role = rot.ROLE_ACTIVE
                    lease.status = rot.ACTIVE
                    lease.started = now
        elif isinstance(action, rot.StopLease):
            for lease in self.leases:
                if lease.id == action.lease_id:
                    lease.status = rot.STOPPED
                    lease.finished = now
        elif isinstance(action, rot.MarkDraining):
            for lease in self.leases:
                if lease.id == action.lease_id:
                    lease.draining = True
                    lease.draining_since = now

    def run(self) -> ReplayResult:
        now = self.start
        while now <= self.end:
            self._apply_deaths(now)
            self._complete_starting(now)
            self._expire(now)
            plan = rot.plan(
                now,
                self.cfg,
                self._account_views(now),
                [lease.view() for lease in self.leases],
                backend_load=None,
            )
            for action in plan.actions:
                self._execute(now, action)
            serviceable = self._serviceable()
            self.result.ticks += 1
            self.result.min_serviceable = min(self.result.min_serviceable, serviceable)
            self.result.max_serviceable = max(self.result.max_serviceable, serviceable)
            if serviceable >= self.target:
                self.result.serviceable_ticks += 1
            # 恢复时延：死亡后第一次 serviceable 回到 target 的 tick
            # （多次死亡同时 pending 时分别计时）。
            still_pending: list[tuple[float, str]] = []
            for died_at, lease_id in self._pending_recovery:
                if serviceable >= self.target:
                    self.result.successor_latencies_s.append(now - died_at)
                else:
                    still_pending.append((died_at, lease_id))
            self._pending_recovery = still_pending
            self.result.samples.append(
                {
                    "t": round(now - self.start, 1),
                    "serviceable": serviceable,
                    "leases": [
                        f"{lease.name}:{lease.role}:{lease.status}" for lease in self.leases
                    ],
                }
            )
            now += self.tick_s
        result = self.result
        result.ratio = (
            float(result.serviceable_ticks) / float(result.ticks) if result.ticks else 0.0
        )
        lat = sorted(result.successor_latencies_s)
        if lat:
            result.avg_successor_latency_s = sum(lat) / len(lat)
            idx = min(len(lat) - 1, int(round(0.95 * (len(lat) - 1))))
            result.p95_successor_latency_s = lat[idx]
        if result.min_serviceable == 10**9:
            result.min_serviceable = 0
        return result


def replay_l5r3(
    *,
    cfg: rot.RotationConfig | None = None,
    ready_delay_s: float = 90.0,
    tick_s: float = L5R3_TICK_S,
    accounts: list[ReplayAccount] | None = None,
    deaths: Iterable[dict[str, Any]] | None = None,
    start: float = L5R3_START,
    end: float = L5R3_END,
    residents: int = 3,
    target_serviceable: int | None = None,
) -> ReplayResult:
    """回放 L5R3 窗口（默认参数 = 新逻辑 + 6 账号 × 8 starts/day）。

    默认仍是 L2FIX3 的口径（固定 8），L2FIX4 的动态预算场景走
    ``replay_l5r3_dynamic``：同一个回放器、只换预算与起步条数。
    """
    if cfg is None:
        cfg = rot.RotationConfig(
            enabled=True,
            lead_s=3600.0,
            window_s=6 * 3600.0,
            pool=rot.PoolConfig(min_serving=3),
        )
    return _Runner(
        start=start,
        end=end,
        cfg=cfg,
        ready_delay_s=ready_delay_s,
        tick_s=tick_s,
        accounts=accounts or _default_accounts(),
        deaths=L5R3_DEATHS if deaths is None else deaths,
        residents=residents,
        target=target_serviceable,
    ).run()


def dynamic_budget_allocation(
    account_count: int = 6,
    *,
    mean_lifetime_s: float = rot.FALLBACK_MEAN_LIFETIME_S,
    min_serving: int = 0,
    safety_factor: float = rot.DEFAULT_BUDGET_SAFETY_FACTOR,
    lifetime_source: str | None = None,
) -> rot.BudgetAllocation:
    """按账号数推导的每账号 starts 预算（回放用的纯函数，与生产同一公式）。"""
    floor = rot.starts_budget_floor(account_count, min_serving)
    source = lifetime_source or (
        "events" if mean_lifetime_s != rot.FALLBACK_MEAN_LIFETIME_S else "fallback"
    )
    return rot.derive_budget_allocation(
        0.0,
        account_count,
        floor,
        mean_lifetime_s,
        lifetime_source=source,
        lifetime_samples=len(L5R3_UPTIMES_S),
        safety_factor=safety_factor,
        reason="replay",
    )


def _accounts_with_budget(
    account_count: int, budget: rot.Budget
) -> list[ReplayAccount]:
    return [
        ReplayAccount(slug=slug, backend=backend, budget=budget)
        for slug, backend in L5R3_ACCOUNTS[:account_count]
    ]


def replay_l5r3_dynamic(
    *,
    account_count: int = 6,
    mean_lifetime_s: float = rot.FALLBACK_MEAN_LIFETIME_S,
    safety_factor: float = rot.DEFAULT_BUDGET_SAFETY_FACTOR,
    min_serving: int | None = None,
    residents: int | None = None,
    target_serviceable: int = 3,
    ready_delay_s: float = 90.0,
    tick_s: float = L5R3_TICK_S,
) -> tuple[rot.BudgetAllocation, ReplayResult]:
    """用动态调配的预算回放 L5R3 窗口（ROOTFIX-L2FIX4）。

    ``min_serving`` 默认 0 = 按账号数推导（N=6 → 3）；``residents`` 默认
    等于 floor（稳态 3 条）。``residents=floor+1`` 是“预算能不能养 buffer”
    的对照场景：N=6 推导出 12 starts/账号/天，4 条常驻只需 11.05，养得起。
    """
    floor = rot.starts_budget_floor(account_count, int(min_serving or 0))
    alloc = dynamic_budget_allocation(
        account_count,
        mean_lifetime_s=mean_lifetime_s,
        min_serving=int(min_serving or 0),
        safety_factor=safety_factor,
    )
    budget = rot.Budget(
        max_hours_24h=24.0,
        max_hours_7d=24.0 * 7.0,
        max_starts_24h=int(alloc.per_account_starts),
    )
    cfg = rot.RotationConfig(
        enabled=True,
        lead_s=3600.0,
        window_s=6 * 3600.0,
        budget_safety_factor=safety_factor,
        pool=rot.PoolConfig(min_serving=int(min_serving or 0)),
    )
    result = _Runner(
        start=L5R3_START,
        end=L5R3_END,
        cfg=cfg,
        ready_delay_s=ready_delay_s,
        tick_s=tick_s,
        accounts=_accounts_with_budget(account_count, budget),
        deaths=L5R3_DEATHS,
        residents=floor if residents is None else int(residents),
        target=int(target_serviceable),
    ).run()
    return alloc, result


def budget_projection_table(
    *,
    account_counts: Iterable[int] = (4, 6, 8),
    mean_lifetime_s: float = rot.FALLBACK_MEAN_LIFETIME_S,
    safety_factor: float = rot.DEFAULT_BUDGET_SAFETY_FACTOR,
) -> dict[str, Any]:
    """N=4/6/8 三档的推导值对照（报告用）。

    同时给出“这套预算能可持续养多少条常驻租约”与“floor+1 需要多少”：

    * ``sustainable_residents = N × cap × mean_h ÷ 24``；
    * ``residents_needed = floor``（稳态）与 ``floor + 1``（buffer）。
    """
    mean_h = float(mean_lifetime_s) / 3600.0
    rows: list[dict[str, Any]] = []
    for n in account_counts:
        floor = rot.starts_budget_floor(int(n))
        cap = rot.derive_starts_budget(int(n), floor, mean_lifetime_s, safety_factor=safety_factor)
        rows.append(
            {
                "accounts": int(n),
                "floor": floor,
                "starts_per_account": cap,
                "total_starts_24h": cap * int(n),
                "required_starts_per_day": floor * 24.0 / mean_h,
                "sustainable_residents": cap * int(n) * mean_h / 24.0,
                "floor_plus_one_needs_per_day": (floor + 1) * 24.0 / mean_h,
            }
        )
    return {
        "mean_lifetime_s": float(mean_lifetime_s),
        "mean_lifetime_h": round(mean_h, 4),
        "safety_factor": float(safety_factor),
        "rows": rows,
    }


def lifetime_stats(uptimes: Iterable[float] = L5R3_UPTIMES_S) -> dict[str, float]:
    """运行时寿命分布 + 维持 floor 所需的 starts/day（容量数学）。"""
    values = sorted(float(x) for x in uptimes)
    n = len(values)
    mean = sum(values) / n if n else 0.0
    median = (
        values[n // 2]
        if n % 2
        else (values[n // 2 - 1] + values[n // 2]) / 2.0
    )
    return {
        "n": float(n),
        "min_s": values[0] if values else 0.0,
        "median_s": median,
        "mean_s": mean,
        "max_s": values[-1] if values else 0.0,
        "mean_h": mean / 3600.0,
    }


def capacity_math(
    *,
    uptimes: Iterable[float] = L5R3_UPTIMES_S,
    accounts: int = 6,
    floor: int = 3,
    starts_cap_per_account: int | None = None,
) -> dict[str, Any]:
    """``floor`` 所需启动速率 vs 账号 starts 配额能提供的上限。

    ``starts/day = floor / E[lifetime] * 86400``；可用上限 =
    ``accounts * starts_cap_per_account``。差值 < 0 时 99% 在数学上不可达，
    报告必须给出**可达上限**而不是继续调参。
    """
    stats = lifetime_stats(uptimes)
    mean_s = stats["mean_s"] or 1.0
    required_per_day = floor / mean_s * 86400.0
    caps = {}
    for cap in (3, 8, 10, 12, 16, 20):
        supply = accounts * cap
        caps[cap] = {
            "supply_starts_per_day": supply,
            "sustainable_floor": supply * mean_s / 86400.0,
            "feasible": supply >= required_per_day,
        }
    out: dict[str, Any] = {
        "lifetime": stats,
        "floor": floor,
        "accounts": accounts,
        "required_starts_per_day": required_per_day,
        "required_starts_per_account_per_day": required_per_day / accounts,
        "caps": caps,
    }
    if starts_cap_per_account is not None:
        out["selected_cap"] = caps.get(starts_cap_per_account)
    return out


def _main() -> None:  # pragma: no cover - 手动复算入口
    import json

    result = replay_l5r3()
    alloc, dyn = replay_l5r3_dynamic()
    _, buffered = replay_l5r3_dynamic(residents=4)  # floor 3 + 1 条 buffer
    _, floor4 = replay_l5r3_dynamic(min_serving=4)
    _, peak = replay_l5r3_dynamic(min_serving=5, residents=5)
    print(
        json.dumps(
            {
                "l5r3_replay_cap8": result.as_dict(),
                "dynamic_allocation": alloc.as_dict(),
                "dynamic_replay_floor3": dyn.as_dict(),
                "dynamic_replay_buffer4": buffered.as_dict(),
                "dynamic_replay_min_serving4": floor4.as_dict(),
                "dynamic_replay_min_serving5": peak.as_dict(),
                "budget_projection_table": budget_projection_table(),
                "capacity_math_cap8": capacity_math(starts_cap_per_account=8),
                "capacity_math_cap12": capacity_math(starts_cap_per_account=12),
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":  # pragma: no cover
    _main()
