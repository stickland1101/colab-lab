#!/usr/bin/env python3
"""租约热轮转的纯决策层。

设计约束
--------
* 决策不碰网络/线程/磁盘：输入是 ``now`` + 账号/租约快照，输出是一组 Action。
  真正的副作用（LeaseManager.create/stop、bridge draining、affinity 改写）
  由 RotationController 执行；本模块因此可以完全离线单测。
* 硬不变量：**后继 lease 到 READY（active）之前，绝不停旧的 active lease。**
* 兜底：临期且既没有 warm、又没有可用账号时，发出一次 FallbackRescue，
  让控制器在旧租约自然断掉前把工作区拉回来（best-effort、每租约仅一次）。
* 账号选择复用 scheduler 的语义：停用 / 冷却 / 最小间隔 / 失败退避，再叠加
  24h / 7d 的滚动预算。Google 不公布真实配额，所以预算只是软约束，靠
  412/429 反馈修正。

术语
----
* active：当前接流量的 lease（``role="active"``）。
* warm：提前拉起、等待接棒的后继 lease（``role="warm"``）。
* pool：在轮转之外额外分担流量的池成员（``role="pool"``）。``plan()`` 只在
  本轮没有任何轮转动作时才计算 pool 的扩容/缩容；轮转优先，pool 让路。
* draining：active 已确定要下线，新流量不应再进入；等会话数归零或硬上限到后 stop。
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

import sentinel

# 租约状态（与 executor_lease.py 保持一致）
STARTING = "starting"
ACTIVE = "active"
STOPPING = "stopping"
STOPPED = "stopped"
FAILED = "failed"
LOST = "lost"

HOLDING_STATUSES = {STARTING, ACTIVE, STOPPING}
TERMINAL_STATUSES = {STOPPED, FAILED, LOST}

# 租约角色
ROLE_ACTIVE = "active"
ROLE_WARM = "warm"
ROLE_POOL = "pool"

#: “任一后端因 load 被拒新会话”的连续 tick 数（固定 2，不做成配置）。
POOL_REJECT_TICKS = 2
#: “任一后端因内存被拒 admit”的连续 tick 数（与 load 拒接脱节的第三条触发，
#: 固定 2，不做成配置）。信号由控制器累计成 mem_reject_ticks。
POOL_MEM_REJECT_TICKS = 2

#: pool 租约 TTL（秒）；expires_at - TTL 即建租约时间。
POOL_LEASE_TTL_S = 11 * 3600
#: 新建池成员的最短寿命：躲过 scale_in_minutes(10min) 的“出生即低负载”窗口。
POOL_MIN_AGE_S = 30 * 60

#: 预算预警阈值（软预算，只是提前告警，不阻断分配）。
#: hours_24h 超过上限的 70%，或 starts_24h 达到 cap-1 时发 budget_warning。
BUDGET_WARN_HOURS_RATIO = 0.7
BUDGET_WARN_STARTS_MARGIN = 1

#: 失败租约把账号踢出候选的“近期”窗口（秒）：``[0, 900)`` 内失败过的账号
#: 不再被选，超出窗口即恢复可选。
#:
#: 取值论证：控制器 ``BACKOFF_SCHEDULE_S`` 的最后一档就是 900s（bring-up 的
#: 失败退避上限，1m→2m→4m→8m→15m），plan 层这层排除是“同一决策/同一退避
#: 周期里别在刚死过的号上原地重试”的最后一道保险，因此与之对齐：
#:   * 更长 → 控制器已经放行了，plan 还压着号，白白推迟补位（ROOTFIX-L1FIX
#:     修的正是这种“无期限压着号”的死锁）；
#:   * 更短 → 落在退避期内仍可能被同一/相邻 tick 重选，重复撞 412。
#: 2000 秒级、小时级都不行：它们的量级已经是“历史记录”，与“近期”无关。
#: 窗口是半开区间：恰好 900s 前结束的租约已算窗口外，避免时钟抖动把号锁死。
FAILED_LEASE_EXCLUDE_S: float = 900.0

#: 已确认死亡的租约把账号踢出候选的冷却窗口（秒）。
#:
#: 与 ``FAILED_LEASE_EXCLUDE_S`` 分开的理由（ROOTFIX-L2FIX3）：900s 的窗口
#: 是为“拉起失败/状态不明”设计的（同一个号连续撞 412 的代价很高），但
#: **运行时被 Colab 回收**（relay death event / 探活 lost）时 runtime 已经
#: 不在了，账号本身并没有被惩罚。把这类死亡也压 900s，等于 6 个号的池子
#: 每次回收都要空等 15 分钟，L5R3 实测补位时延 912s 正是这么来的。
#:
#: 120s 的论证：补位的最小时延预算是 allocate + create_session + bootstrap
#: （实测 60–120s），给同号留一个“刚回收完、可能还在重调度”的短冷却即可；
#: 真正的异常（连续拉起失败）仍走 ``BACKOFF_SCHEDULE_S`` 的指数退避。
DEATH_BACKOFF_S: float = 120.0

#: 短命死亡阈值（秒）：runtime 存活 < 900s 就被回收，视为“短命”。
#: Google 侧约 300s 回收空闲 runtime，中位存活 6.3 分钟（P0 事故口径），
#: 因此短命死亡不能只给 120s 冷却——同一账号会立刻被再选中、再被回收，
#: 24h 内把 88 次创建额度烧光。短命按账号做指数退避。
SHORT_LIVED_S: float = 900.0

#: 短命死亡的账号级指数退避档位（秒）：120 → 600 → 1800 → 7200。
SHORT_LIVED_BACKOFF_S: tuple[float, ...] = (120.0, 600.0, 1800.0, 7200.0)

#: 连续短命死亡达到这个次数后，休整时间**至少** 7200s。
#: 第 3 次连续短命仍按档位只给 1800s 不够：这说明该账号/该时段被回收的
#: 概率极高，继续换号试只是把 churn 摊到别的账号上。
SHORT_LIVED_REST_MIN_S: float = 7200.0
SHORT_LIVED_TRIP_COUNT: int = 3

#: 全局创建速率上限默认值（次/小时）：池补位 + warm 补位合计。
#: active 接班（failover/emergency create）不受此限，否则 active 死了也补不上。
DEFAULT_MAX_CREATES_PER_HOUR: int = 8


def short_lived_backoff(failures: int) -> float:
    """第 ``failures`` 次连续短命死亡应休整多少秒。

    档位 120 → 600 → 1800 → 7200；连续第 3 次起强制 ≥7200s
    （``SHORT_LIVED_REST_MIN_S``）。次数 <=0 按第 1 次处理。
    """
    n = max(1, int(failures))
    delay = SHORT_LIVED_BACKOFF_S[min(n, len(SHORT_LIVED_BACKOFF_S)) - 1]
    if n >= SHORT_LIVED_TRIP_COUNT:
        delay = max(delay, SHORT_LIVED_REST_MIN_S)
    return float(delay)


def is_short_lived(lifetime_s: float | None) -> bool:
    """这条死亡的 runtime 寿命是否算“短命”（未知按短命处理，宁可多退避）。"""
    if lifetime_s is None:
        return True
    lifetime = float(lifetime_s)
    if not math.isfinite(lifetime) or lifetime <= 0:
        return True
    return lifetime < SHORT_LIVED_S


#: 单条 bring-up 超过这个时间仍是 STARTING → 视为“卡住”，允许在另一个
#: 账号并行再拉一条（并行度见 ``RotationConfig.max_parallel_bringups``）。
#: 取值与 ``DEATH_BACKOFF_S`` 对齐：正常 bootstrap 60–120s，超过 2 分钟
#: 还没 READY 基本不是“再等几秒就好”，继续串行等待会拖住整个池的补位。
DEFAULT_BRINGUP_GRACE_S: float = 120.0
#: 同时在 STARTING 的租约上限（并行 bring-up 的硬上限）。
#: 2 = 允许“首选账号卡住时换下一个账号”，但不允许无界并发把账号槽位
#: 和 starts 配额一次打光。
DEFAULT_MAX_PARALLEL_BRINGUPS: int = 2


# ── 账号用量与预算 / starts 预算按账号数动态调配（ROOTFIX-L2FIX4）────────────
#
# 固定“每账号 8 次/天”是错误的预算模型：需要的启动速率是
# ``floor / 平均寿命 × 24h``，它只随 **floor 和寿命**变，跟账号数无关；
# 把总量平摊到 N 个账号才是每个账号的额度。账号增减时 N 变，额度必须跟着
# 重算，否则 6 个号时够用的 floor 会被 N 个号摊薄（或反过来白占配额）。

#: 实测运行时均值寿命（秒）——L5R3 窗口 5 条已确认死亡租约的均值
#: （312/300/8333/5759/11374 → 5215.6s = 1.4488h）。历史样本不足时回退到
#: 这个值，调用方**必须**在日志里标注 ``fallback``。
FALLBACK_MEAN_LIFETIME_S: float = 5215.6

#: 寿命估计的最小样本条数：少于它就不用这份估计（L5R3 的证据量是 5 条，
#: 这里放宽到 3：太少时均值的方差比“回退到实测值”更大）。
MIN_LIFETIME_SAMPLES: int = 3

#: 安全系数：L2FIX3「≥12 留 buffer」的口径。
#: floor=3 / N=6 / mean=5215.6s 时：3×24÷1.4488×1.45÷6 = 12.01 → 12。
DEFAULT_BUDGET_SAFETY_FACTOR: float = 1.45

#: 每账号每日 starts 预算的硬上下限（clamp 的两端）。
#: 下限 8 = 旧默认值，任何账号至少还能拉起一个 floor 周期的后继；
#: 上限 20 = L2FIX3 报告里扛住 L5R3 级突发（17.6/账号/天）的上界。
STARTS_BUDGET_MIN: int = 8
STARTS_BUDGET_MAX: int = 20

#: 量化容限：寿命均值是滚动估计（本身带 ±20% 噪声），
#: 12.01 这种小数点后两位的余数不应多占一个 starts 配额。
STARTS_BUDGET_EPS: float = 0.05

#: 寿命估计的漂移阈值：与上次取用的均值偏离超过 ±20% 就重算预算。
STARTS_BUDGET_DRIFT_RATIO: float = 0.20


@dataclass(frozen=True)
class Budget:
    """账号的软预算。数值是经验值，不是 Google 的真实配额。"""

    max_hours_24h: float = 4.0
    max_hours_7d: float = 20.0
    max_starts_24h: int = 3


@dataclass(frozen=True)
class Usage:
    hours_24h: float = 0.0
    hours_7d: float = 0.0
    starts_24h: int = 0


@dataclass(frozen=True)
class AccountView:
    slug: str
    backend: str  # 例如 colab-a / colab-b，必须与 relay -backend 一致
    enabled: bool = True
    cooldown_until: float = 0.0
    consecutive_failures: int = 0
    last_used: float | None = None
    usage: Usage = field(default_factory=Usage)
    budget: Budget = field(default_factory=Budget)
    #: 分配退避：bring-up 失败后的冷却截止时间（由控制器持久化到状态文件）。
    backoff_until: float = 0.0
    #: 连续 bring-up 失败次数（指数退避的档位）。
    backoff_failures: int = 0
    #: 已确认死亡后的短冷却截止时间（与 bring-up 退避分开；上限
    #: ``DEATH_BACKOFF_S``）。
    death_backoff_until: float = 0.0


@dataclass(frozen=True)
class LeaseView:
    id: str
    account: str
    name: str  # backend 名（serve -name / relay -backend）
    status: str
    role: str = ""  # active / warm / ""（旧记录）
    created: float = 0.0
    started: float | None = None
    expires_at: float | None = None
    draining: bool = False
    draining_since: float | None = None
    finished: float | None = None
    unassigned: bool = False
    #: 探活 degraded：bridge 已停接新会话，但仍可继续服务已有会话。
    #: degraded 的 active 属于“不健康”，可以在 warm READY 时提前交接。
    degraded: bool = False
    #: 死亡已确认（探活 lost / relay death event 落到终态）：可以立即释放
    #: 账号槽位，不等 ``unassign_after_s``。状态不明（stopped）时保持 False。
    death_confirmed: bool = False
    #: 历史哨兵标记（由 ``mark_colab_sentinel`` 写进租约记录）。仅供审计/读回；
    #: 排空豁免只认 marker，**不会**据这些历史字段重新启用（见 ``_drain_exempt_ids``）。
    sentinel: bool = False
    skip_drain: bool = False


@dataclass(frozen=True)
class PoolConfig:
    """轮转之外的额外算力池（``role="pool"``）的扩容/缩容参数。

    负载口径是 ``load1 / cpu``（每核 load）。缩容永远只挑 pool 成员，active
    不在候选里；扩容在轮转动作存在的 tick 让路。
    """

    #: 默认关闭：pool 会额外占 runtime，必须由运维显式打开。
    #: 池成员数没有固定上限，只受空闲账号数约束。
    enabled: bool = False
    #: 可服务租约下限（active+warm+pool 里 status=ACTIVE 的条数）。
    #: 0 = 按映射后账号数 N 自动推导：N<=3 → 2，N>=4 → ceil(N/2)，上限 N-1。
    #: >0 = 显式覆盖（仍然不超过 N-1，始终留 1 个账号做轮换/故障储备）。
    min_serving: int = 0
    scale_out_load_per_cpu: float = 3.5
    scale_out_ticks: int = 3
    scale_in_load_per_cpu: float = 1.5
    scale_in_minutes: float = 10.0
    drain_timeout_s: float = 600.0


@dataclass(frozen=True)
class RotationConfig:
    #: 默认关闭：轮转会在两个账号上同时占 runtime，必须由运维显式打开。
    enabled: bool = False
    lead_s: float = 900.0  # 提前多久拉起后继（bootstrap + probe + 排空）
    window_s: float = 6 * 3600.0  # 一次租约计划服务时长
    drain_timeout_s: float = 300.0  # draining 预期排空时长；超期只告警，不触发 Stop（P0-2）
    drain_max_s: float = 3600.0  # 自 draining 起的绝对最长等待；到点即 Stop（即使还有会话）
    drain_min_remaining_s: float = 600.0  # 旧租约剩余寿命低于此值即 Stop（即使还有会话）
    unassign_after_s: float = 900.0  # stop 后多久释放 runtime（0 = 不自动释放）
    min_interval_s: float = 30.0  # 同账号两次分配的礼貌间隔
    min_window_s: float = 1800.0  # 预算不足 30 分钟就不用这个号
    #: 单账号 bring-up 超过这个时间仍 STARTING → 允许跨账号并行补位。
    bringup_grace_s: float = DEFAULT_BRINGUP_GRACE_S
    #: 并行 STARTING 的租约上限（跨账号补位，防止一个号卡住拖住全池）。
    max_parallel_bringups: int = DEFAULT_MAX_PARALLEL_BRINGUPS
    #: 动态 starts 预算的安全系数（>1 = buffer）。1.45 = L2FIX3「≥12 留 buffer」
    #: 的口径：N=6、floor=3、寿命 5215.6s 时推导出 12/账号/天。
    budget_safety_factor: float = DEFAULT_BUDGET_SAFETY_FACTOR
    pool: PoolConfig = field(default_factory=PoolConfig)
    #: 全局创建速率上限（次/小时，池补位 + warm 补位合计）；0 = 不限制。
    #: 超限时暂停 warm/pool 补位并告警 ``create_rate_limited``；active 接班
    #: （failover / emergency create）永远放行。默认 8 次/小时。
    max_creates_per_hour: int = DEFAULT_MAX_CREATES_PER_HOUR
    #: 端口保留集（rotation.json 顶层 ``reserved_ports``）：自动分配与端口
    #: 对账都跳过。默认空——正常靠宿主试绑探测兜底；这个开关用于“现在是空
    #: 的但永远别分配”的端口（宿主 nginx stream 的 Xray 入站等）。
    reserved_ports: tuple[int, ...] = ()


# ── Action：决策层唯一输出 ──────────────────────────────────────────────────


@dataclass(frozen=True)
class CreateLease:
    account: str
    backend: str
    ttl_s: float
    role: str = ROLE_WARM


@dataclass(frozen=True)
class MarkDraining:
    lease_id: str
    backend: str


@dataclass(frozen=True)
class ClearDraining:
    backend: str


@dataclass(frozen=True)
class Promote:
    lease_id: str
    backend: str


@dataclass(frozen=True)
class StopLease:
    lease_id: str
    force_unassign: bool = False


@dataclass(frozen=True)
class UnassignLease:
    lease_id: str


@dataclass(frozen=True)
class FallbackRescue:
    """临期且后继无望时的 last-resort 抢救；只拉工作区，不动租约。"""

    lease_id: str
    backend: str


@dataclass(frozen=True)
class Alert:
    kind: str
    message: str


@dataclass
class Plan:
    now: float
    active: LeaseView | None = None
    warm: LeaseView | None = None
    pool: list[LeaseView] = field(default_factory=list)
    actions: list[Any] = field(default_factory=list)
    candidates: list[dict[str, Any]] = field(default_factory=list)
    reason: str = ""


# ── 账号选择 ────────────────────────────────────────────────────────────────


def _still_holding(lease: LeaseView) -> bool:
    return lease.status in HOLDING_STATUSES


# ── 池子规模：按账号数动态推导 ──────────────────────────────────────────────


#: 参与轮转/池子的租约角色（旧记录 role="" 不算：没有 backend 名可用于建租约）。
SERVING_ROLES = (ROLE_ACTIVE, ROLE_WARM, ROLE_POOL)


def derive_min_serving(account_count: int) -> int:
    """按映射后账号数 N 推导可服务租约下限。

    * N = 0 → 0（没有账号就不该有下限）、N = 1 → 1；
    * N <= 3 → 2（至少 active + 一条后备，runtime 突然被回收时有 warm 可接）；
    * N >= 4 → ceil(N / 2)（最多占用一半账号，另一半留给轮换/故障）；
    * 上限 N-1：始终留 1 个账号不占，避免账号全被占用时 rotate 拿不到号
      （所以 N=2 实际是 1）。

    实测：0→0, 1→1, 2→1, 3→2, 4→2, 5→3, 6→3, 7→4, 10→5。
    """
    n = int(account_count)
    if n <= 0:
        return 0
    if n == 1:
        return 1
    auto = 2 if n <= 3 else math.ceil(n / 2)
    return max(1, min(auto, n - 1))


def max_serving(account_count: int) -> int:
    """可服务租约上限：N-1，始终留 1 个账号做轮换/故障储备。"""
    n = int(account_count)
    if n <= 0:
        return 0
    return max(1, n - 1)


def effective_min_serving(cfg: RotationConfig, account_count: int) -> int:
    """生效的 min_serving：0=自动推导，>0=显式覆盖（仍受 N-1 上限约束）。"""
    n = int(account_count)
    if n <= 0:
        return 0
    cap = max_serving(n)
    explicit = int(getattr(cfg.pool, "min_serving", 0) or 0)
    if explicit > 0:
        return max(1, min(explicit, cap))
    return derive_min_serving(n)


def starts_budget_floor(account_count: int, min_serving: int = 0) -> int:
    """预算推导用的 floor：与 ``effective_min_serving`` 同一口径。

    ``min_serving=0`` → 按账号数 N 自动推导（N≤3 → 2，N≥4 → ceil(N/2)，
    上限 N-1）；显式覆盖时用覆盖值（仍受 N-1 约束）。
    """
    n = int(account_count)
    if n <= 0:
        return 0
    cap = max_serving(n)
    explicit = int(min_serving or 0)
    if explicit > 0:
        return max(1, min(explicit, cap))
    return derive_min_serving(n)


def derive_starts_budget(
    account_count: int,
    floor: int,
    mean_lifetime_s: float,
    *,
    safety_factor: float = DEFAULT_BUDGET_SAFETY_FACTOR,
    min_starts: int = STARTS_BUDGET_MIN,
    max_starts: int = STARTS_BUDGET_MAX,
) -> int:
    """每账号每日 starts 预算 = clamp(ceil(floor×24÷寿命h×安全系数÷N), 8, 20)。

    * ``floor``：要维持的可服务租约数（见 ``starts_budget_floor``）；
    * ``mean_lifetime_s``：运行时平均寿命（秒），≤0 时用回退值；
    * ``safety_factor``：>1 的 buffer（默认 1.45 = L2FIX3 的 ≥12 口径）；
    * 量化：向上取整，但余数 < ``STARTS_BUDGET_EPS`` 视为噪声（12.01 → 12）。

    参考值（mean=5215.6s、safety=1.45）：

    ===== ===== ==========
    N     floor 每账号 starts
    ===== ===== ==========
    3     2     16
    4     2     12
    5     3     15
    6     3     12
    7     4     14
    8     4     12
    12    6     12
    ===== ===== ==========
    """
    n = max(1, int(account_count))
    mean_s = float(mean_lifetime_s)
    if not math.isfinite(mean_s) or mean_s <= 0:
        mean_s = FALLBACK_MEAN_LIFETIME_S
    mean_h = mean_s / 3600.0
    fl = max(0, int(floor))
    safety = float(safety_factor) if math.isfinite(float(safety_factor)) else 1.0
    if safety <= 0:
        safety = 1.0
    raw = fl * 24.0 / mean_h * safety / float(n)
    value = int(math.ceil(raw - STARTS_BUDGET_EPS))
    lo = max(0, int(min_starts))
    hi = max(lo, int(max_starts))
    return max(lo, min(hi, value))


@dataclass(frozen=True)
class BudgetAllocation:
    """一次 starts 预算推导的完整输入/输出（写日志与状态文件用）。"""

    accounts: int
    floor: int
    mean_lifetime_s: float
    safety_factor: float
    per_account_starts: int
    total_starts_24h: int
    lifetime_source: str  # "events" | "leases" | "fallback"
    lifetime_samples: int
    at: float
    reason: str  # "init" | "accounts_changed" | "floor_changed" | "lifetime_drift"

    @property
    def mean_lifetime_h(self) -> float:
        return self.mean_lifetime_s / 3600.0

    @property
    def fallback(self) -> bool:
        return self.lifetime_source == "fallback"

    def as_dict(self) -> dict[str, Any]:
        return {
            "accounts": self.accounts,
            "floor": self.floor,
            "mean_lifetime_s": round(self.mean_lifetime_s, 1),
            "mean_lifetime_h": round(self.mean_lifetime_h, 4),
            "safety_factor": self.safety_factor,
            "per_account_starts": self.per_account_starts,
            "total_starts_24h": self.total_starts_24h,
            "lifetime_source": self.lifetime_source,
            "lifetime_samples": self.lifetime_samples,
            "at": self.at,
            "reason": self.reason,
        }


def derive_budget_allocation(
    now: float,
    account_count: int,
    floor: int,
    mean_lifetime_s: float,
    *,
    lifetime_source: str = "fallback",
    lifetime_samples: int = 0,
    safety_factor: float = DEFAULT_BUDGET_SAFETY_FACTOR,
    reason: str = "init",
) -> BudgetAllocation:
    """把 (N, floor, 寿命) 变成一条可落盘/可记录的预算推导结果。"""
    n = max(0, int(account_count))
    mean_s = float(mean_lifetime_s)
    if not math.isfinite(mean_s) or mean_s <= 0:
        # 与 derive_starts_budget 同一回退：记录值也必须是实际用上的均值，
        # 否则日志/状态里会出现“均值 0 却推导出 12”的矛盾。
        mean_s = FALLBACK_MEAN_LIFETIME_S
    per = (
        derive_starts_budget(n, floor, mean_s, safety_factor=safety_factor)
        if n > 0
        else 0
    )
    return BudgetAllocation(
        accounts=n,
        floor=int(floor),
        mean_lifetime_s=mean_s,
        safety_factor=float(safety_factor),
        per_account_starts=per,
        total_starts_24h=per * n,
        lifetime_source=str(lifetime_source),
        lifetime_samples=int(lifetime_samples),
        at=float(now),
        reason=str(reason),
    )


def apply_budget_allocation(
    base: Budget,
    allocation: BudgetAllocation | None,
    *,
    starts_explicit: bool = False,
) -> Budget:
    """把推导出的 starts 套到账号基础预算上（手动优先）。

    * ``starts_explicit=True``（rotation.json 里显式写了 ``max_starts_24h``）
      → **原样返回**，手动值永远不被推导覆盖；
    * 否则只替换 ``max_starts_24h``，小时预算保持账号自己的值：现有语义里
      24h/7d 预算都是 **runtime 小时**，没有“7 天 starts”这个口径，
      所以“周预算按日预算×7 同步”只对小时数成立（默认 24h/168h）。
    """
    if starts_explicit or allocation is None:
        return base
    return Budget(
        max_hours_24h=base.max_hours_24h,
        max_hours_7d=base.max_hours_7d,
        max_starts_24h=int(allocation.per_account_starts),
    )


def lifetime_drifted(
    previous_mean_s: float,
    current_mean_s: float,
    threshold: float = STARTS_BUDGET_DRIFT_RATIO,
) -> bool:
    """寿命估计漂移是否超过阈值（相对变化，``previous<=0`` 视为需要重算）。"""
    prev = float(previous_mean_s)
    cur = float(current_mean_s)
    if not math.isfinite(prev) or not math.isfinite(cur) or prev <= 0 or cur <= 0:
        return True
    return abs(cur - prev) / prev > float(threshold)


def serviceable_leases(
    leases: Iterable[LeaseView], unreachable: Iterable[str] = ()
) -> list[LeaseView]:
    """可服务租约：status=ACTIVE 且探活可达的 active/warm/pool。

    READY 才算（starting 不算）；``unreachable`` 是后端名（租约的 ``name``）
    集合，由控制器按探活/健康快照判定。只按 status 计数会把“status=active
    但端口从未监听”的租约算成可服务（L5R2：serviceable=4，实际只有 2 条可达），
    于是 ``min_serving`` 永远满足、再也不会补位。
    """
    dead = {str(name) for name in unreachable if name}
    return [
        lease
        for lease in leases
        if lease.status == ACTIVE
        and lease.role in SERVING_ROLES
        and lease.name not in dead
    ]


def budget_warnings(now: float, accounts: Iterable[AccountView]) -> list[Alert]:
    """预算预警：24h 用量超 70% 上限，或 starts_24h 达到 cap-1。

    纯函数，供控制器每 tick 调用后写进 alerts（kind=budget_warning）。
    消息里不带时间戳，方便控制器的连续去重。
    """
    out: list[Alert] = []
    for acc in accounts:
        budget = acc.budget
        if budget.max_hours_24h > 0:
            used = acc.usage.hours_24h
            if used > budget.max_hours_24h * BUDGET_WARN_HOURS_RATIO:
                out.append(
                    Alert(
                        "budget_warning",
                        f"账号 {acc.slug} 24h 用量 {used:.1f}h 超上限 "
                        f"{budget.max_hours_24h:.0f}h 的 70%",
                    )
                )
        if budget.max_starts_24h > 0:
            warn_at = max(1, budget.max_starts_24h - BUDGET_WARN_STARTS_MARGIN)
            if acc.usage.starts_24h >= warn_at:
                out.append(
                    Alert(
                        "budget_warning",
                        f"账号 {acc.slug} 24h 启动 {acc.usage.starts_24h} 次，"
                        f"上限 {budget.max_starts_24h}",
                    )
                )
    return out


def _warm_stuck(warm: LeaseView, now: float, cfg: RotationConfig) -> bool:
    """warm 超过预期 bootstrap 时间还没 READY；调用方应发告警而不是静默等。"""
    started = warm.started or warm.created or now
    return now - started >= max(cfg.lead_s, 60.0)


def _pick_active(leases: Iterable[LeaseView]) -> LeaseView | None:
    rows = list(leases)
    explicit = [lease for lease in rows if lease.role == ROLE_ACTIVE]
    if explicit:
        # 只有 holding 的才算“当前在服务”；failed/lost 要返回给上层做故障转移；
        # 全是 stopped 时返回 None，让 plan 走“重新起一个 active”的路径。
        holding = [lease for lease in explicit if _still_holding(lease)]
        if holding:
            return max(holding, key=lambda lease: lease.created)
        failed = [lease for lease in explicit if lease.status in (FAILED, LOST)]
        if failed:
            return max(failed, key=lambda lease: lease.created)
        return None
    # 兼容旧记录：没有 role 时，把 active/starting 视为当前。
    legacy = [lease for lease in rows if lease.role == "" and lease.status in (ACTIVE, STARTING)]
    if legacy:
        return max(legacy, key=lambda lease: lease.created)
    return None


def _pick_warm(leases: Iterable[LeaseView]) -> LeaseView | None:
    # STOPPING 的 warm 已经在收尾，不能拿来当“后继已就绪/正在拉起”的证据。
    rows = [
        lease for lease in leases if lease.role == ROLE_WARM and lease.status in (STARTING, ACTIVE)
    ]
    return max(rows, key=lambda lease: lease.created) if rows else None


def _pick_pool(leases: Iterable[LeaseView]) -> list[LeaseView]:
    """holding 的 pool 租约（按 created 升序）。

    pool 是多实例，和 ``_pick_active`` / ``_pick_warm`` 不同，这里返回列表。
    终态（stopped/failed/lost）的 pool 租约不算在册，不占池容量。
    """
    rows = [lease for lease in leases if lease.role == ROLE_POOL and _still_holding(lease)]
    return sorted(rows, key=lambda lease: lease.created)


def _pick_pool_takeover(leases: Iterable[LeaseView], now: float) -> LeaseView | None:
    """挑一个能接管 active 的健康池租约：role=pool、status=active（已就绪，
    不含还在 bootstrap 的 starting）、未 draining、未过期，剩余时间最长
    的优先。没有时返回 None（调用方再走 bootstrap）。

    这是 active 死亡且无 warm 就绪时的兜底：池租约已经跑着一个健康
    runtime，直接把它提升为 active，比从零 bootstrap 新租约更快，也
    不需要空闲账号（bootstrap 在账号全被池占满时会拿不到账号）。
    """
    best: LeaseView | None = None
    for lease in leases:
        if lease.role != ROLE_POOL:
            continue
        if lease.status != ACTIVE or lease.draining:
            continue
        if lease.expires_at is not None and lease.expires_at <= now:
            continue
        if best is None:
            best = lease
            continue
        best_rem = best.expires_at if best.expires_at is not None else float("inf")
        rem = lease.expires_at if lease.expires_at is not None else float("inf")
        if rem > best_rem:
            best = lease
    return best


def load_per_cpu(entry: Any) -> float | None:
    """从 ``backend_load[backend]`` 取每核 load。

    优先用调用方预计算好的 ``load_per_cpu``；否则用 ``load1 / cpu``。
    缺失、非数值、``cpu <= 0`` 一律返回 None（未知），调用方必须保守处理。
    """
    if not isinstance(entry, dict):
        return None
    raw = entry.get("load_per_cpu")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and math.isfinite(raw):
        return float(raw)
    load = entry.get("load1")
    cpu = entry.get("cpu")
    if isinstance(load, bool) or isinstance(cpu, bool):
        return None
    if not isinstance(load, (int, float)) or not isinstance(cpu, (int, float)):
        return None
    if not math.isfinite(load) or not math.isfinite(cpu) or cpu <= 0:
        return None
    return float(load) / float(cpu)


def _entry_number(entry: Any, key: str) -> float | None:
    if not isinstance(entry, dict):
        return None
    raw = entry.get(key)
    if isinstance(raw, bool) or not isinstance(raw, (int, float)) or not math.isfinite(raw):
        return None
    return float(raw)


def _pool_hot(entry: Any, cfg: RotationConfig) -> bool:
    """该后端连续 ``scale_out_ticks`` 个 tick 每核 load 都超扩容阈值。"""
    ratio = load_per_cpu(entry)
    ticks = _entry_number(entry, "hot_ticks")
    return (
        ratio is not None
        and ratio > cfg.pool.scale_out_load_per_cpu
        and ticks is not None
        and ticks >= cfg.pool.scale_out_ticks
    )


def _pool_rejected(entry: Any) -> bool:
    """该后端连续 ``POOL_REJECT_TICKS`` 个 tick 因 load 拒掉新会话。"""
    ticks = _entry_number(entry, "reject_ticks")
    return ticks is not None and ticks >= POOL_REJECT_TICKS


def _pool_memory_rejected(entry: Any) -> bool:
    """该后端连续 ``POOL_MEM_REJECT_TICKS`` 个 tick 因内存被拒 admit。

    与 load 口径完全独立：即使 load1/cpu 很低、reject_ticks 为 0，只要
    内存门连续拒绝也照常扩容（P0：内存门与扩容触发脱节）。
    """
    ticks = _entry_number(entry, "mem_reject_ticks")
    return ticks is not None and ticks >= POOL_MEM_REJECT_TICKS


def _pool_low_enough(entry: Any, cfg: RotationConfig, now: float) -> bool:
    """缩容的单后端条件：低负载、持续够久、会话少、且没有活连接。

    连接数读不到也按“不知道有没有连接”保守不缩（不猜 0）。
    """
    connections = _entry_number(entry, "connections")
    if connections is None or connections != 0:
        return False
    ratio = load_per_cpu(entry)
    if ratio is None or ratio >= cfg.pool.scale_in_load_per_cpu:
        return False
    low_since = _entry_number(entry, "low_since")
    if low_since is None or now - low_since < cfg.pool.scale_in_minutes * 60.0:
        return False
    sessions = _entry_number(entry, "sessions")
    max_sessions = _entry_number(entry, "max_sessions")
    if sessions is None or max_sessions is None or max_sessions <= 0:
        return False
    return sessions < max_sessions / 2.0


def _pool_serving_backends(active: LeaseView | None, pool: list[LeaseView]) -> list[str]:
    """负载判断要看“当前在接流量的后端”。

    有 pool 成员时只看非 draining 的成员（缩容中的成员正在退出，不参与
    “全部 hot / 全部 low” 的判断）；pool 为空时退回当前 active——否则池
    永远无法从 0 扩起来。
    """
    members = [lease.name for lease in pool if lease.status == ACTIVE and not lease.draining]
    if members:
        return members
    if not pool and active is not None and active.name:
        return [active.name]
    return []


def _in_rotation_lead_window(
    active: LeaseView | None, warm: LeaseView | None, now: float, cfg: RotationConfig
) -> bool:
    """是否处于轮转的 lead/交接窗口；此时不启动新的 pool 扩缩容动作。

    常驻 warm 是稳态（active 健康 + warm READY），不能当成交接窗口：否则池子
    永远没有机会扩容。只有真的在交接（active 临期/draining/degraded，或 warm
    还在 bootstrap）时 pool 才让路。
    """
    if active is None or active.status == STARTING:
        return True
    if active.draining:
        return True
    if warm is not None and warm.status == STARTING:
        return True
    if warm is not None and warm.status == ACTIVE and _active_should_drain(active, now, cfg):
        return True
    if active.expires_at is not None and active.expires_at - now <= cfg.lead_s:
        return True
    return False


def _drain_exempt_ids(
    leases: Iterable[LeaseView], marker: Any = None
) -> frozenset[str]:
    """marker 授权为排空豁免的租约 id 集合（Colab 哨兵账号）。

    只认 marker（经 ``sentinel.load_marker()`` 载入并归一的 v2 形状）：

    * marker 缺失/空（``{"leases": {}}``）→ 返回空集，于是 plan 行为与接线前
      **逐字等价**（照常按临期/降级产生 MarkDraining）；
    * 只有租约记录上的历史 ``sentinel`` / ``skip_drain`` 字段而 marker 缺失时，
      不会据此重新启用豁免（这两个字段不参与判定）。
    """
    rows = sentinel.normalize_marker(marker).get("leases", {}) if marker is not None else {}
    if not rows:
        return frozenset()
    exempt: set[str] = set()
    for view in leases:
        rec = {"id": str(view.id), "account": str(view.account), "provider": "colab"}
        if sentinel.drain_exempt(rec, marker):
            exempt.add(str(view.id))
    return frozenset(exempt)


def _active_should_drain(
    active: LeaseView, now: float, cfg: RotationConfig
) -> bool:
    """当前 active 是否到了可以交接的时候。

    * 已 draining：继续交接流程；
    * degraded（探活不健康，bridge 已停接新会话）：提前交接；
    * 剩余寿命 <= lead_s（临期）。

    健康且 remaining > lead_s 的 active **绝不**因为 warm READY 就被 draining，
    否则常驻 warm 会让每次 warm 就绪都把健康的 active 踢掉。

    排空豁免（Colab 哨兵账号）由 ``_plan_rotation`` 在 MarkDraining 决策处单独
    识别（见 ``drain_exempt_ids``），本函数保持纯函数。
    """
    if active.draining:
        return True
    if active.degraded:
        return True
    if active.expires_at is None:
        return False
    return active.expires_at - now <= cfg.lead_s


def budget_exhausted_reason(
    usage: "Usage", budget: "Budget", cfg: RotationConfig
) -> str | None:
    """账号预算是否已不允许**新建** runtime；返回原因，放行返回 None。

    plan 的 ``pick_account``/``_granted_window`` 与控制器执行动作前的兜底都
    调这一个函数，保证“池补位 / warm / active 接班”三条路径口径一致：
    starts_24h 打顶，或剩余 24h/7d 可服务时长扣掉 lead 后不够 min_window_s。
    """
    if usage.starts_24h >= budget.max_starts_24h:
        return "预算不足：24h 启动次数已达上限"
    remain_24h = (budget.max_hours_24h - usage.hours_24h) * 3600.0
    remain_7d = (budget.max_hours_7d - usage.hours_7d) * 3600.0
    avail = min(cfg.window_s, remain_24h, remain_7d)
    if avail - cfg.lead_s < cfg.min_window_s:
        return "预算不足（24h/7d 可服务时长不够）"
    return None


def _granted_window(acc: AccountView, cfg: RotationConfig) -> tuple[float, float] | None:
    """返回 (lease TTL, 实际可服务时长)；预算不足返回 None。

    TTL 包含 lead：runtime 从 allocate 就开始算时间，提前拉起的 lead 会吃掉
    租约窗口，所以 TTL = 可服务时长 + lead。
    """
    if budget_exhausted_reason(acc.usage, acc.budget, cfg) is not None:
        return None
    remain_24h = (acc.budget.max_hours_24h - acc.usage.hours_24h) * 3600.0
    remain_7d = (acc.budget.max_hours_7d - acc.usage.hours_7d) * 3600.0
    avail = min(cfg.window_s, remain_24h, remain_7d)
    granted = avail - cfg.lead_s
    return granted + cfg.lead_s, granted


def _eligibility(
    acc: AccountView, now: float, cfg: RotationConfig, holding: set[str], exclude: set[str]
) -> tuple[bool, str]:
    if not acc.enabled:
        return False, "已停用"
    if acc.slug in exclude:
        return False, "当前 active，跳过"
    if acc.slug in holding:
        return False, "占用中：该号还有一个 runtime"
    if acc.cooldown_until > now:
        return False, f"冷却中：还剩 {int(acc.cooldown_until - now)} 秒"
    if acc.backoff_until > now:
        return False, f"启动失败退避中：还剩 {int(acc.backoff_until - now)} 秒"
    if acc.death_backoff_until > now:
        return False, f"确认死亡冷却中：还剩 {int(acc.death_backoff_until - now)} 秒"
    if acc.last_used is not None and now - acc.last_used < cfg.min_interval_s:
        return False, f"刚用过：距上次 {int(now - acc.last_used)} 秒"
    if acc.usage.starts_24h >= acc.budget.max_starts_24h:
        return False, "预算不足：24h 启动次数已达上限"
    if budget_exhausted_reason(acc.usage, acc.budget, cfg) is not None:
        # 24h/7d 可服务时长不够：本 tick 不要创建（执行层还会再卡一次）。
        return False, "预算不足（24h/7d 可服务时长不够）"
    return True, "可用"


def _failure_time(lease: LeaseView) -> float | None:
    """租约“什么时候失败的”：``finished`` 优先，回退 ``created``。

    ``finished`` 未回填的老记录用 ``created`` 近似（失败的租约寿命通常很短，
    用建租约时间当作失败时间只会让窗口边界更保守几秒）。两者都缺失/为 0 时
    返回 None，表示无法判断时间。
    """
    if lease.finished is not None:
        return float(lease.finished)
    if lease.created:
        return float(lease.created)
    return None


def _failure_recency_key(lease: LeaseView) -> tuple[float, float]:
    """按失败时间排序的 key（时间未知的排最旧，再按 created 定序）。"""
    at = _failure_time(lease)
    return (at if at is not None else float("-inf"), lease.created)


def latest_failed_warm(leases: Iterable[LeaseView]) -> LeaseView | None:
    """最近失败的一条 warm 租约（按失败时间，跟租约存储顺序无关）。"""
    rows = [
        lease for lease in leases if lease.role == ROLE_WARM and lease.status in (FAILED, LOST)
    ]
    return max(rows, key=_failure_recency_key) if rows else None


def failure_exclude_window(lease: LeaseView, lead_s: float = 900.0) -> float:
    """这条失败租约应该把账号踢出候选多久。

    * 运行时活过/没活过 ``lead_s`` 都已无关紧要：只要 ``death_confirmed``
      （租约曾经 READY，随后探活 lost / relay death event 确认）就是 runtime
      被回收 → ``DEATH_BACKOFF_S``：runtime 已经不在，账号本身没有被惩罚；
    * 还没 READY 就失败（bring-up 失败）→ ``FAILED_LEASE_EXCLUDE_S``：
      这是账号/配额问题，必须压更久，避免连续撞 412。

    L5R3 证据：colab-c 只活了 312s/300s，但它是 READY 后被回收，不是
    bring-up 失败。旧逻辑按 ``lifetime < lead_s`` 归类，把每次回收都记成
    bring-up 失败，最终累到 ``failures=8, delay=900s``。
    """
    if lease.death_confirmed:
        return DEATH_BACKOFF_S
    return FAILED_LEASE_EXCLUDE_S


def failed_account_is_recent(
    lease: LeaseView,
    now: float,
    window_s: float | None = None,
    *,
    lead_s: float = 900.0,
) -> bool:
    """这条租约是否算“近期失败”：failed/lost 且失败时间落在窗口内。

    窗口不传时按失败类型自动选：正常运行时被回收用 ``DEATH_BACKOFF_S``，
    bring-up 失败用 ``FAILED_LEASE_EXCLUDE_S``（见 ``failure_exclude_window``）。

    时间戳完全缺失（``finished``/``created`` 都没有）时保守地按“近期”处理：
    拿不到时间就无法证明它已经过期，宁可少选一个号，也不要在刚失败的账号上
    重试。控制器的 ``bringup_backoff`` 也仍然独立生效（退避期内
    ``acc.backoff_until`` 会挡住）。
    """
    if lease.status not in (FAILED, LOST):
        return False
    ref = _failure_time(lease)
    if ref is None:
        return True
    if window_s is None:
        window_s = failure_exclude_window(lease, lead_s)
    return (now - ref) < float(window_s)


def recently_failed_accounts(
    now: float,
    leases: Iterable[LeaseView],
    *,
    roles: tuple[str, ...] | None = None,
    window_s: float | None = None,
    lead_s: float = 900.0,
) -> set[str]:
    """近期失败过（窗口内）的租约账号集合。

    这个集合只用于“本 tick 不要在这个号上原地重试”。它必须有时间界限：租约
    存储保留全部历史 lost/failed 行（实测 113 条，其中 lost warm 有 25 小时前
    的），无界排除会让这些账号永久失去候选资格，min_serving 补位因此死锁
    （ROOTFIX-L1FIX）。时间界限外的失败由控制器 ``bringup_backoff`` 与
    账号自身的冷却/预算各自把关。

    L5R3：窗口按失败类型分层——正常运行时被回收只压 ``DEATH_BACKOFF_S``
    （120s），bring-up 失败才压 ``FAILED_LEASE_EXCLUDE_S``（900s）。
    """
    out: set[str] = set()
    for lease in leases:
        if not lease.account:
            continue
        if roles is not None and lease.role not in roles:
            continue
        if failed_account_is_recent(lease, now, window_s, lead_s=lead_s):
            out.add(lease.account)
    return out


def pick_account(
    now: float,
    cfg: RotationConfig,
    accounts: Iterable[AccountView],
    leases: Iterable[LeaseView],
    *,
    exclude: Iterable[str] = (),
) -> tuple[AccountView | None, list[dict[str, Any]]]:
    """按调度器同款语义挑号；返回 (账号, 候选评估表)。"""
    holding = {lease.account for lease in leases if _still_holding(lease)}
    exclude_set = set(exclude)
    rows: list[dict[str, Any]] = []
    usable: list[AccountView] = []
    for acc in accounts:
        ok, reason = _eligibility(acc, now, cfg, holding, exclude_set)
        grant = _granted_window(acc, cfg)
        if ok and grant is None:
            ok, reason = False, "预算不足（24h/7d 可服务时长不够）"
        rows.append(
            {
                "slug": acc.slug,
                "backend": acc.backend,
                "ok": ok,
                "reason": reason,
                "granted_s": grant[1] if grant else 0.0,
                "consecutive_failures": acc.consecutive_failures,
                "backoff_until": acc.backoff_until,
                "backoff_failures": acc.backoff_failures,
                "death_backoff_until": acc.death_backoff_until,
                "last_used": acc.last_used,
                "hours_24h": acc.usage.hours_24h,
                "hours_7d": acc.usage.hours_7d,
                "starts_24h": acc.usage.starts_24h,
            }
        )
        if ok:
            usable.append(acc)
    # 跨账号优先：先按连续失败/退避档位排，再按 starts 配额压力排（24h 启动
    # 次数越接近上限越靠后），最后才看 last_used/slug。这样首选账号在
    # bring-up 退避或 starts 吃紧时，本 tick 就会把机会给下一个号，而不是
    # 等整个池一起退避。
    def _starts_pressure(a: AccountView) -> float:
        cap = int(a.budget.max_starts_24h or 0)
        if cap <= 0:
            return 0.0
        return float(a.usage.starts_24h) / float(cap)

    usable.sort(
        key=lambda a: (
            a.backoff_failures,
            _starts_pressure(a),
            a.consecutive_failures,
            a.last_used or 0.0,
            a.slug,
        )
    )
    rows.sort(key=lambda r: (not r["ok"], r["consecutive_failures"], r["slug"]))
    return (usable[0] if usable else None), rows


# ── 主决策 ──────────────────────────────────────────────────────────────────


def _apply_create_rate_limit(out: Plan, cfg: RotationConfig, creates_last_hour: int) -> None:
    """全局创建速率熔断：超限时去掉 warm/pool 的 CreateLease 并告警。

    ``creates_last_hour`` 是最近 1 小时**实际创建**的租约条数（由控制器按
    租约存储的 ``created`` 统计后传入）。上限 ``max_creates_per_hour``
    （默认 8）只约束 warm/pool 补位；``role=active`` 的接班动作是故障转移，
    被限流会让“active 死了也补不上”，必须放行。

    按动作顺序放行到上限为止：used=7、cap=8 时仍允许 1 条补位。
    """
    cap = int(getattr(cfg, "max_creates_per_hour", 0) or 0)
    if cap <= 0:
        return
    used = max(0, int(creates_last_hour or 0))
    allowed = max(0, cap - used)
    if allowed <= 0:
        kept: list[Any] = []
        dropped = 0
        for action in out.actions:
            if isinstance(action, CreateLease) and action.role != ROLE_ACTIVE:
                dropped += 1
                continue
            kept.append(action)
        if dropped:
            out.actions = kept
            out.actions.append(
                Alert(
                    "create_rate_limited",
                    f"近 1h 已创建 {used} 次 ≥ 上限 {cap}，暂停 warm/pool 补位 {dropped} 条",
                )
            )
            if out.reason:
                out.reason = f"{out.reason} + create rate limited"
            else:
                out.reason = "create rate limited"
        return
    kept = []
    issued = 0
    dropped = 0
    for action in out.actions:
        if isinstance(action, CreateLease) and action.role != ROLE_ACTIVE:
            if issued >= allowed:
                dropped += 1
                continue
            issued += 1
        kept.append(action)
    if dropped:
        out.actions = kept
        out.actions.append(
            Alert(
                "create_rate_limited",
                f"近 1h 已创建 {used} 次，逼近上限 {cap}，本轮只放行 {issued} 条补位、"
                f"暂停 {dropped} 条",
            )
        )


def plan(
    now: float,
    cfg: RotationConfig,
    accounts: Iterable[AccountView],
    leases: Iterable[LeaseView],
    *,
    active_sessions: int | None = None,
    rescued_leases: Iterable[str] = (),
    backend_load: dict[str, dict[str, Any]] | None = None,
    unreachable_backends: Iterable[str] = (),
    creates_last_hour: int = 0,
    marker: dict[str, Any] | None = None,
) -> Plan:
    """``_plan_impl`` 的结果再过一遍全局创建速率熔断（P0-1）。"""
    if marker is None:
        # 标记加载统一走 sentinel.load_marker()（缺失/空文档归一为 {"leases": {}}）。
        marker = sentinel.load_marker()
    out = _plan_impl(
        now,
        cfg,
        accounts,
        leases,
        active_sessions=active_sessions,
        rescued_leases=rescued_leases,
        backend_load=backend_load,
        unreachable_backends=unreachable_backends,
        marker=marker,
    )
    _apply_create_rate_limit(out, cfg, creates_last_hour)
    return out


def _plan_impl(
    now: float,
    cfg: RotationConfig,
    accounts: Iterable[AccountView],
    leases: Iterable[LeaseView],
    *,
    active_sessions: int | None = None,
    rescued_leases: Iterable[str] = (),
    backend_load: dict[str, dict[str, Any]] | None = None,
    unreachable_backends: Iterable[str] = (),
    marker: dict[str, Any] | None = None,
) -> Plan:
    """给出一轮轮转 + pool 应该执行的动作。

    ``active_sessions``：当前 active 后端上的会话/任务数；None 表示未知，
    此时 draining 只等硬上限（P0-2：``drain_timeout_s`` 不再触发 Stop，
    只作超期告警的预期时长）。

    ``rescued_leases``：控制器状态里已经抢救过的 lease id；同一租约不再
    发兜底动作，避免每 30 秒重复拉一次工作区。

    ``backend_load``：backend 名 → 负载快照（``load1`` / ``cpu`` /
    ``sessions`` / ``max_sessions``，以及控制器维护的连续计数
    ``hot_ticks`` / ``reject_ticks`` / ``mem_reject_ticks`` / ``low_since``
    和 ``connections``）。
    为 None 时 pool 分支整体跳过，轮转分支完全不受影响。

    ``unreachable_backends``：控制器探活/健康快照判定不可达的后端名集合，
    与 ``weight_inputs`` 的 ``unreachable`` 同源。这些租约即便 ``status=active``
    也不计入可服务数（``serviceable_leases``），于是 ``min_serving`` 按可达数
    判定并继续补位；pool 扩容上限也用同一口径。

    顺序：

    1. 先算轮转（bootstrap / 交接 / failover / 停租约）；
    2. 再算常驻容量（``_capacity_actions``）：可服务租约 < ``min_serving`` 时
       立即建租约补齐，并保证始终有一条 READY warm；这一步与轮转动作同轮
       并发（active 当 tick 死掉 → 接管 + 补回后备两条动作一起给出），不受
       ``pool.enabled`` 开关影响（开关只控制负载驱动的扩缩容）；
    3. 本轮已有动作时 pool 让路；否则先补失联的池成员，再收尾已 draining 的
       成员（连接数归 0 或 drain 超时 → StopLease），再缩容，最后扩容
       （每 tick 最多 1 台）。
    """
    accounts = list(accounts)
    leases = list(leases)
    unreachable = {str(name) for name in unreachable_backends if name}
    out = _plan_rotation(
        now,
        cfg,
        accounts,
        leases,
        active_sessions=active_sessions,
        rescued_leases=rescued_leases,
        marker=marker,
    )
    if not cfg.enabled:
        return out
    # 常驻容量：min_serving 不足立即补齐（不看负载、不等 lead 窗口），与
    # 本轮的 failover 动作同轮并发（死亡当 tick 就同时接管 + 补回后备）。
    out.actions += _capacity_actions(now, cfg, accounts, leases, out, unreachable)
    if not cfg.pool.enabled:
        return out
    # 轮转优先：只要本轮有动作（建 warm、drain、promote、stop、告警等），
    # pool 就整轮让路。例外：只是“确认死亡后立即释放旧 runtime”的
    # UnassignLease 不算占用决策——它恰恰是为了当 tick 腾出槽位，不能反过来
    # 把 pool 补位挡一轮（L5R3：释放与补位必须在同一 tick 发生）。
    if out.actions and not all(isinstance(a, UnassignLease) for a in out.actions):
        return out
    out.pool = _pick_pool(leases)
    # 失联/失败的池成员当 tick 补位：不依赖任何负载信号，不等
    # hot_ticks/reject_ticks 攒够，也不等后端健康探测。
    replaced = _pool_replace_dead(out, now, cfg, accounts, leases)
    if replaced:
        out.actions += replaced
        out.reason = "pool replace lost"
        return out
    # 缺负载信号时跳过扩缩容，不影响任何轮转决策。
    if backend_load is None:
        return out
    _apply_pool(out, now, cfg, accounts, leases, backend_load, unreachable)
    return out


def _capacity_actions(
    now: float,
    cfg: RotationConfig,
    accounts: list[AccountView],
    leases: list[LeaseView],
    out: Plan,
    unreachable: set[str] = frozenset(),
) -> list[Any]:
    """常驻容量：min_serving 不足立即补齐 + 始终保持 1 条后备 warm。

    规则（不看负载、不等 lead 窗口）：

    * 本轮已经在建 active（bootstrap / active 死亡后紧急重建）→ 本轮不补，
      等它 READY；否则会在同一 tick 同时占两个 runtime，还可能拿不到账号；
    * 没有 warm 且还有账号余量 → 建 warm（“常驻 warm”：runtime 突然被回收时
      有现成的后继可接管，不用从零 bootstrap）；
    * 有 warm 但 READY 服务数 < min_serving → 建 pool 补到下限；
    * 服务数上限 max_serving = N-1（始终留 1 个账号做轮换/故障储备）。

    与 failover 同轮并发：active 本 tick 刚 LOST/FAILED 时，接管动作
    （Promote）和这里补 warm 的 CreateLease 会出现在同一份 plan 里。
    """
    active = out.active
    if active is None:
        return []
    if any(isinstance(a, CreateLease) and a.role == ROLE_ACTIVE for a in out.actions):
        return []
    n = sum(1 for acc in accounts if acc.enabled)
    floor = effective_min_serving(cfg, n)
    if floor <= 0:
        return []
    cap = max_serving(n)
    stopped_ids = {a.lease_id for a in out.actions if isinstance(a, StopLease)}
    promoted_ids = {a.lease_id for a in out.actions if isinstance(a, Promote)}
    live = [lease for lease in leases if lease.id not in stopped_ids]
    serving = len(serviceable_leases(live, unreachable))
    warm_left = [
        lease
        for lease in live
        if lease.role == ROLE_WARM and lease.status in (STARTING, ACTIVE)
        and lease.id not in promoted_ids
    ]
    pending_warm = any(isinstance(a, CreateLease) and a.role == ROLE_WARM for a in out.actions)
    pending_pool = any(isinstance(a, CreateLease) and a.role == ROLE_POOL for a in out.actions)
    # 跨账号并行 bring-up：单条 STARTING 超过 bringup_grace_s 还是没 READY，
    # 就是“这个号卡住了”，不能让它把整个池拖住。并行度上限
    # max_parallel_bringups（含本轮已给出的 CreateLease）。
    starting = [
        lease
        for lease in live
        if lease.status == STARTING and lease.role in SERVING_ROLES
    ]
    pending_creates = sum(1 for a in out.actions if isinstance(a, CreateLease))
    parallel_limit = max(1, int(cfg.max_parallel_bringups or 1))
    parallel_ok = len(starting) + pending_creates < parallel_limit

    def _stalled(lease: LeaseView) -> bool:
        ref = lease.started or lease.created or now
        return now - float(ref) >= float(cfg.bringup_grace_s)

    stalled = [lease for lease in starting if _stalled(lease)]
    fresh_starting = [lease for lease in starting if not _stalled(lease)]
    # active 还在正常 bootstrap（未超过 grace）→ 等它，别抢账号。
    if active.status == STARTING and not (stalled and parallel_ok):
        return []
    # 旧语义：已有活跃 bring-up 时不再开第二条（避免重复占 runtime）；
    # 只有“卡住的 bring-up + 还有并行额度”才放行换账号重试。
    bringup_blocked = bool(fresh_starting) or (bool(starting) and not parallel_ok)
    # 卡住的 warm 不能当作“后继已在路上”：它可能永远不 READY，必须允许
    # 在另一个账号并行再拉一条。
    warm_valid = [lease for lease in warm_left if lease not in stalled]
    # 刚死掉的账号本轮不重选：runtime 被回收/建租约失败通常不是“这一秒就好”的
    # 瞬时故障，立刻重选同一个账号只会又撞一次（故障当 tick 补位要换账号）。
    # 正常运行时被回收只压 DEATH_BACKOFF_S（120s），bring-up 失败才压 900s。
    dead_accounts = recently_failed_accounts(now, leases, lead_s=cfg.lead_s)
    exclude = dead_accounts | {
        a.account for a in out.actions if isinstance(a, CreateLease)
    } | {lease.account for lease in starting if lease.account}

    # floor >= 2 时没有后备 warm 就要补一条（常驻 warm）；floor=1 是运维显式
    # 选择的单租约模式（例如刚上线、账号只有 2 个），此时不额外占 runtime。
    want_warm = (
        not warm_valid
        and not pending_warm
        and serving < cap
        and (floor >= 2 or serving < floor)
        and not bringup_blocked
    )
    want_pool = (
        bool(warm_valid)
        and serving < floor
        and serving < cap
        and not pending_pool
        and not bringup_blocked
    )
    if not want_warm and not want_pool:
        return []
    role = ROLE_WARM if want_warm else ROLE_POOL
    acc, rows = pick_account(now, cfg, accounts, leases, exclude=exclude)
    out.candidates = rows or out.candidates
    why = "resident warm" if want_warm else "min_serving top-up"
    if acc is None:
        if serving < floor:
            return [
                Alert(
                    "min_serving_unmet",
                    f"可服务租约 {serving} < min_serving {floor}，但没有可用账号（{why}）",
                )
            ]
        return []
    grant = _granted_window(acc, cfg)
    if grant is None:  # pragma: no cover - pick_account 已过滤预算不足
        return [Alert("min_serving_unmet", f"可服务租约不足 {floor}，选中账号预算不足（{why}）")]
    out.reason = f"{out.reason} + {why}" if out.reason else why
    return [CreateLease(acc.slug, acc.backend, grant[0], role)]


def _plan_rotation(
    now: float,
    cfg: RotationConfig,
    accounts: list[AccountView],
    leases: list[LeaseView],
    *,
    active_sessions: int | None = None,
    rescued_leases: Iterable[str] = (),
    marker: dict[str, Any] | None = None,
) -> Plan:
    """纯轮转决策（原来的 ``plan()`` 主体）。"""
    out = Plan(now=now)
    if not cfg.enabled:
        out.reason = "rotation disabled"
        return out

    active = _pick_active(leases)
    warm = _pick_warm(leases)
    out.active, out.warm = active, warm
    # Colab 排空豁免：只认 marker 授权（空/缺 marker → 空集 → 行为与接线前逐字等价）。
    drain_exempt_ids = _drain_exempt_ids(leases, marker)
    # 近期失败过的 warm 账号不能在同一条决策里被再次选中；否则 warm bootstrap
    # 失败后会立即在同一账号上重试，连续撞 412/惩罚态。
    # “近期”= FAILED_LEASE_EXCLUDE_S 窗口内（与 bring-up 退避上限对齐）：租约
    # 存储保留全部历史 lost/failed 行，无界排除会让账号永久失去候选资格。
    failed_warm_accounts = recently_failed_accounts(
        now, leases, roles=(ROLE_WARM,), lead_s=cfg.lead_s
    )

    # 旧租约 stop 后按策略释放 runtime；幂等，由执行器标记 unassigned。
    # 同一账号上已经有新的 holding 租约时绝不能 unassign：那会拔掉新执行端。
    live_accounts = {lease.account for lease in leases if _still_holding(lease) and lease.account}
    if cfg.unassign_after_s > 0:
        for lease in leases:
            if lease.unassigned or lease.account in live_accounts:
                continue
            # 已确认死亡（探活 lost / 异常断开终态）：runtime 已经不在，
            # 立即释放账号槽位，不等 900s。L5R3 死租约 02:47:37→03:02:37
            # 才 CreateLease（912s）就是这个等待。
            # 只处理“还记在窗口内”的死亡：启动时读到的历史 lost 行（几小时/
            # 几天前）不要再对早已不存在的 runtime 发 release。
            if lease.status in (FAILED, LOST):
                ref = lease.finished if lease.finished is not None else lease.created
                fresh_window = max(float(cfg.unassign_after_s), DEATH_BACKOFF_S)
                if ref and (now - float(ref)) <= fresh_window:
                    out.actions.append(UnassignLease(lease.id))
                continue
            # 状态不明（stopped，但不知道远端是否真的退出）：保留等待，
            # 避免强制 unassign 把账号推进 412/惩罚态。
            if (
                lease.status == STOPPED
                and lease.finished is not None
                and now - lease.finished >= cfg.unassign_after_s
            ):
                out.actions.append(UnassignLease(lease.id))

    # 部分完成的 handoff：Promote 落盘后会有两个 role=active；停掉旧的 holding
    # active，保证 StopLease 跨 tick 幂等地重试。
    if active is not None:
        for lease in leases:
            if (
                lease.role == ROLE_ACTIVE
                and lease.id != active.id
                and _still_holding(lease)
                and lease.status != STOPPING
            ):
                out.actions.append(StopLease(lease.id, False))
        if active.status == STOPPING:
            out.reason = "active stopping"
            return out

    # 没有 active：接 warm，或从零起一个。
    if active is None:
        if warm and warm.status == ACTIVE:
            out.actions += [Promote(warm.id, warm.name), ClearDraining(warm.name)]
            out.reason = "adopt ready warm"
        elif warm:
            if _warm_stuck(warm, now, cfg):
                out.actions.append(
                    Alert("successor_stuck", f"warm {warm.id} 仍未 READY（{warm.status}）")
                )
            out.reason = "wait for warm"
        else:
            # 兜底：没有 warm 就绪时，先看有没有健康的池租约能直接接管。
            # 池租约已在跑，直接提升比 bootstrap 更快，且不需要空闲账号
            #（账号全被池占满时 bootstrap 拿不到账号，只会报 no_account）。
            pool = _pick_pool_takeover(leases, now)
            if pool is not None:
                out.actions += [Promote(pool.id, pool.name), ClearDraining(pool.name)]
                out.reason = "adopt healthy pool"
            else:
                acc, rows = pick_account(now, cfg, accounts, leases, exclude=failed_warm_accounts)
                out.candidates = rows
                if acc:
                    grant = _granted_window(acc, cfg)
                    assert grant is not None
                    out.actions.append(CreateLease(acc.slug, acc.backend, grant[0], ROLE_ACTIVE))
                    out.reason = "bootstrap first lease"
                else:
                    out.actions.append(Alert("no_account", "没有可用账号"))
                    out.reason = "no account"
        return out

    # active 已经 failed/lost：有 warm 就直接接，没有就紧急拉起。
    if active.status in (FAILED, LOST):
        out.actions.append(Alert("active_lost", f"active {active.id} {active.status}"))
        if warm and warm.status == ACTIVE:
            out.actions += [Promote(warm.id, warm.name), ClearDraining(active.name)]
            out.reason = "failover to warm"
        elif warm:
            if _warm_stuck(warm, now, cfg):
                out.actions.append(
                    Alert("successor_stuck", f"warm {warm.id} 仍未 READY（{warm.status}）")
                )
            out.reason = "wait for warm after active loss"
        else:
            # 兜底：先看有没有健康的池租约能直接接管，再考虑 bootstrap。
            pool = _pick_pool_takeover(leases, now)
            if pool is not None:
                out.actions += [Promote(pool.id, pool.name), ClearDraining(active.name)]
                out.reason = "failover to healthy pool"
            else:
                acc, rows = pick_account(
                    now, cfg, accounts, leases, exclude={active.account} | failed_warm_accounts
                )
                out.candidates = rows
                if acc:
                    grant = _granted_window(acc, cfg)
                    assert grant is not None
                    out.actions.append(CreateLease(acc.slug, acc.backend, grant[0], ROLE_ACTIVE))
                    out.reason = "emergency create after active loss"
                else:
                    out.actions.append(Alert("no_account", "active 丢失且没有可用账号"))
                    out.reason = "no account after loss"
        return out

    if active.status == STARTING:
        out.reason = "active starting"
        return out

    # 后继已经没救：清掉 draining，回到“继续用当前”的状态。
    # 告警不做时间界限（与上面的账号排除不同）：告警只是报告“后备曾经失败”，
    # 窗口外的失败也必须留痕，不能用 900s 把它静音；控制器按 kind+message
    # 去重，不会每个 tick 重复刷。这里只把“最近一条”的挑选从存储顺序改成按
    # 失败时间取最新（历史 lost 行的顺序不稳定，旧写法可能报一条很老的记录）。
    lease = latest_failed_warm(leases)
    if lease is not None:
        out.actions.append(Alert("successor_failed", f"warm {lease.id} {lease.status}"))
    if active.draining and not (warm and warm.status in (STARTING, ACTIVE)):
        out.actions.append(
            Alert("draining_without_successor", "后继失败，取消 draining，继续使用当前 lease")
        )
        out.actions.append(ClearDraining(active.name))

    if warm and warm.status == STARTING:
        if _warm_stuck(warm, now, cfg):
            out.actions.append(
                Alert("successor_stuck", f"warm {warm.id} 仍未 READY（{warm.status}）")
            )
        # 卡住的 bring-up 不拖全池：超过 bringup_grace_s 仍在 STARTING 时，
        # 在另一个账号并行再拉一条（并行度由 max_parallel_bringups 限制）。
        # 旧行为是“warm starting”直接 return，直到 lead_s 才告警，等于一个
        # 卡住的号能把后继补位锁死一小时。
        ref = warm.started or warm.created or now
        parallel_limit = max(1, int(cfg.max_parallel_bringups or 1))
        starting = [
            lease
            for lease in leases
            if lease.status == STARTING and lease.role in SERVING_ROLES
        ]
        pending = sum(1 for a in out.actions if isinstance(a, CreateLease))
        if (
            now - float(ref) >= float(cfg.bringup_grace_s)
            and len(starting) + pending < parallel_limit
        ):
            acc, rows = pick_account(
                now,
                cfg,
                accounts,
                leases,
                exclude={warm.account}
                | failed_warm_accounts
                | {lease.account for lease in starting if lease.account},
            )
            out.candidates = rows or out.candidates
            if acc:
                grant = _granted_window(acc, cfg)
                assert grant is not None
                out.actions.append(CreateLease(acc.slug, acc.backend, grant[0], ROLE_WARM))
                out.reason = "warm stuck -> parallel successor bringup"
                return out
        out.reason = "warm starting"
        return out

    # 后继 READY：先 draining，排空后 Promote + Stop。
    # 关键：常驻 warm READY 不等于要交接。只有 active 临期（remaining <= lead_s）、
    # 已经 draining，或 degraded（探活不健康）时才 MarkDraining；否则健康的
    # active 会被常驻 warm 每 tick 踢下去。
    if warm and warm.status == ACTIVE:
        if not active.draining:
            # Colab 排空豁免：marker 命中则永不主动 MarkDraining（后续 tick 不会再
            # 产生），让哨兵账号自然到期后由 failover 接管；空/缺 marker → 空集，
            # 与接线前逐字等价。
            if str(active.id) in drain_exempt_ids:
                out.reason = "warm ready, active drain-exempt"
                return out
            if not _active_should_drain(active, now, cfg):
                out.reason = "warm ready, active healthy"
                return out
            out.actions.append(MarkDraining(active.id, active.name))
            out.reason = "successor ready -> drain"
            return out
        # P0-2：drain_timeout_s 不再触发 Stop，只是“预期排空时长”。
        # 交接条件只剩两条：会话数归零（任何时刻），或硬上限到点。
        elapsed = (now - active.draining_since) if active.draining_since is not None else 0.0
        by_count = active_sessions is not None and active_sessions <= 0
        hard_cap: float | None = None
        if active.draining_since is not None:
            hard_cap = active.draining_since + cfg.drain_max_s
        if active.expires_at is not None:
            expiry_cap = active.expires_at - cfg.drain_min_remaining_s
            hard_cap = expiry_cap if hard_cap is None else min(hard_cap, expiry_cap)
        over_cap = hard_cap is not None and now >= hard_cap
        drained = by_count or over_cap
        if drained:
            out.actions += [
                Promote(warm.id, warm.name),
                StopLease(active.id, False),
                ClearDraining(active.name),
            ]
            out.reason = "handoff complete"
        else:
            out.reason = "draining"
            if active.draining_since is not None and elapsed >= cfg.drain_timeout_s:
                # 超过预期排空时长仍有会话（或读不到数）：告警，不停。
                # 消息里不带 elapsed 秒数，借 _record_alert 的连续去重。
                out.actions.append(
                    Alert(
                        "draining_overdue",
                        f"draining 超时未排空 lease={active.id} backend={active.name} "
                        f"sessions={active_sessions}",
                    )
                )
        return out

    # 没有 ready 的后继：临期才拉起，避免长期占两个 runtime。
    remaining = None if active.expires_at is None else active.expires_at - now
    if remaining is None or remaining > cfg.lead_s:
        out.reason = "healthy" if remaining is None else f"healthy, remaining={remaining:.0f}s"
        return out

    acc, rows = pick_account(
        now, cfg, accounts, leases, exclude={active.account} | failed_warm_accounts
    )
    out.candidates = rows
    if acc:
        grant = _granted_window(acc, cfg)
        assert grant is not None
        out.actions.append(CreateLease(acc.slug, acc.backend, grant[0], ROLE_WARM))
        out.reason = f"create successor, remaining={remaining:.0f}s"
    else:
        out.actions.append(Alert("no_successor", "临期但没有可用账号"))
        # 兜底：本轮 pick_account 没拿到账号，且没有 STARTING/ACTIVE 的 warm
        # （走到这里 warm 必为空），旧租约会在 lead_s 内自然断掉。此时先
        # best-effort 抢救工作区，宁可多拉一次也不要白白丢掉未提交内容。
        # 阈值就是 lead_s，不再引入新配置；去重由控制器传入的已抢救集合做。
        done = set(rescued_leases)
        if warm is None and active.id and active.name and active.id not in done:
            out.actions.append(FallbackRescue(active.id, active.name))
        out.reason = "no successor account"
    return out


# ── pool 扩缩容 ─────────────────────────────────────────────────────────────


def _pool_replace_dead(
    out: Plan,
    now: float,
    cfg: RotationConfig,
    accounts: list[AccountView],
    leases: list[LeaseView],
) -> list[Any]:
    """pool 成员 lost/failed 时当 tick 补一台（每 tick 最多 1 台）。

    失联成员的 backend 不能再被选：它刚刚失败，立刻在同账号重试只会再撞
    一次 412；候选评估表照常回填到 plan.candidates 供排障。已有 STARTING
    的 pool 成员时不重复补（bootstrap 可能只是慢，不是死）。
    """
    dead = [lease for lease in leases if lease.role == ROLE_POOL and lease.status in (LOST, FAILED)]
    if not dead:
        return []
    if any(lease.role == ROLE_POOL and lease.status == STARTING for lease in leases):
        # pool bootstrap 可能只是慢，不是死；同一成员已有替换在 STARTING 时
        # 不重复补（跨账号并行只用于 warm successor，见 _capacity_actions /
        # _plan_rotation；pool 每 tick 最多补 1 台）。
        return []
    if _in_rotation_lead_window(out.active, out.warm, now, cfg):
        return []
    failed_accounts = {lease.account for lease in dead if lease.account}
    acc, rows = pick_account(now, cfg, accounts, leases, exclude=failed_accounts)
    out.candidates = rows
    if acc is None:
        return [Alert("pool_replace_no_account", "池成员失联但没有可用账号补位")]
    grant = _granted_window(acc, cfg)
    if grant is None:  # pragma: no cover - pick_account 已过滤预算不足
        return [Alert("pool_replace_no_account", "池成员失联但预算不足")]
    return [CreateLease(acc.slug, acc.backend, grant[0], ROLE_POOL)]


def _pool_drain_actions(
    now: float,
    cfg: RotationConfig,
    pool: list[LeaseView],
    backend_load: dict[str, dict[str, Any]],
) -> list[Any]:
    """已 draining 的 pool 成员：连接数归 0 或超时后 Stop。

    active 永远不在这个列表里（pool 由 ``_pick_pool`` 限定 role=pool）。
    连接数未知时只按 pool.drain_timeout_s 计时，宁可多等。
    """
    actions: list[Any] = []
    for lease in pool:
        # 只有仍在服务的 ACTIVE 成员需要 Stop；STOPPING 说明上一轮已经发过
        # Stop（只是状态还没落稳），终态成员更不能再发一次。
        if not lease.draining or lease.status != ACTIVE:
            continue
        connections = _entry_number(backend_load.get(lease.name), "connections")
        drained = connections is not None and connections <= 0
        if not drained and lease.draining_since is not None:
            drained = now - lease.draining_since >= cfg.pool.drain_timeout_s
        if drained:
            actions.append(StopLease(lease.id, False))
    return actions


def _pool_globally_hot(
    active: LeaseView | None,
    pool: list[LeaseView],
    backend_load: dict[str, dict[str, Any]],
    cfg: RotationConfig,
) -> bool:
    """全局门：active 或任一在池后端还热/在拒接时，一律不缩容。

    与扩容的 OR 门对称——热就扩，热就不缩。只看后端快照证据（连续 tick
    超阈值、连续 load 拒接或连续内存拒 admit），读不到时返回 False
    （未知不算热证据）。
    """
    names = [active.name] if active is not None and active.name else []
    names += [lease.name for lease in pool]
    return any(
        _pool_hot(backend_load.get(name), cfg)
        or _pool_rejected(backend_load.get(name))
        or _pool_memory_rejected(backend_load.get(name))
        for name in names
    )


def _pool_age_s(lease: LeaseView, now: float) -> float | None:
    """由 expires_at 反推建租约时间（TTL 11h）后的年龄；推不出返回 None。"""
    if lease.expires_at is None:
        return None
    expires = float(lease.expires_at)
    if not math.isfinite(expires):
        return None
    return now - (expires - POOL_LEASE_TTL_S)


def _pool_scale_in(
    now: float,
    cfg: RotationConfig,
    active: LeaseView | None,
    pool: list[LeaseView],
    backend_load: dict[str, dict[str, Any]],
    accounts: list[AccountView],
    leases: list[LeaseView],
    unreachable: set[str] = frozenset(),
) -> MarkDraining | None:
    """全部 pool 后端持续低负载且会话数低于上限一半 → 挑最闲的成员 drain。

    四条守门（全部满足才缩）：
    1. 全局不热（active 与所有在池后端都不 hot / rejected）；
    2. 成员寿命 >= 30 分钟（expires_at - 11h 反推，推算不到就不缩）；
    3. 候选没有活连接（connections == 0，未知也不缩）；
    4. **缩容下限**：缩完可服务租约数不得低于 min_serving。

    同一时间只允许一个 pool 成员处于 draining/stopping，避免连续缩容把池
    抽空；active 不在候选里，所以轮转主链路不受影响。
    """
    if _pool_globally_hot(active, pool, backend_load, cfg):
        return None
    n = sum(1 for acc in accounts if acc.enabled)
    floor = effective_min_serving(cfg, n)
    serving = len(serviceable_leases(leases, unreachable))
    if floor > 0 and serving - 1 < floor:
        # 缩一台就破下限：不缩（常驻后备优先于省 runtime）。
        return None
    candidates: list[LeaseView] = []
    for lease in pool:
        if lease.status != ACTIVE or lease.draining:
            continue
        age = _pool_age_s(lease, now)
        if age is not None and age >= POOL_MIN_AGE_S:
            candidates.append(lease)
    if not candidates:
        return None
    # 已有成员在退出：先等它走完，本轮不再挑第二个。
    if any(lease.draining or lease.status == STOPPING for lease in pool):
        return None
    if not all(_pool_low_enough(backend_load.get(lease.name), cfg, now) for lease in candidates):
        return None

    def _cost(lease: LeaseView) -> tuple[float, float, str]:
        entry = backend_load.get(lease.name)
        ratio = load_per_cpu(entry)
        sessions = _entry_number(entry, "sessions")
        return (ratio if ratio is not None else 0.0, sessions or 0.0, lease.name)

    target = min(candidates, key=_cost)
    return MarkDraining(target.id, target.name)


def _pool_scale_out(
    now: float,
    cfg: RotationConfig,
    accounts: list[AccountView],
    leases: list[LeaseView],
    pool: list[LeaseView],
    active: LeaseView | None,
    backend_load: dict[str, dict[str, Any]],
    unreachable: set[str] = frozenset(),
) -> list[Any]:
    """扩容 1 台 pool（每 tick 最多 1 台）。

    触发条件（任一）：
    * 任一在池后端每核 load 连续 ``scale_out_ticks`` 个 tick 超阈值；
    * 任一在池后端连续 ``POOL_REJECT_TICKS`` 个 tick 因 load 拒新会话；
    * 任一在池后端连续 ``POOL_MEM_REJECT_TICKS`` 个 tick 因内存被拒 admit。

    从 hot_all 改为 hot_any：热端必须能单独拉起池，不能被一个凉端否决。
    starting / lead 窗口 / 每 tick 1 台 / 账号天花板 / 失败账号不重选等
    守门全部保留，一条不松。

    pool 不设固定配置上限：成员数只受 min_serving 下限与账号数上限
    （``max_serving = N-1``，始终留 1 个账号做轮换/故障储备）约束。任何
    pool 成员还在 starting 或轮转 lead 窗口内都不扩容。
    """
    if any(lease.status == STARTING for lease in pool):
        return []
    if _in_rotation_lead_window(active, _pick_warm(leases), now, cfg):
        return []
    n = sum(1 for acc in accounts if acc.enabled)
    cap = max_serving(n)
    if cap > 0 and len(serviceable_leases(leases, unreachable)) >= cap:
        # 服务上限 N-1：再扩就一个账号储备都不剩了。
        return []

    serving = _pool_serving_backends(active, pool)
    if not serving:
        return []
    entries = [backend_load.get(name) for name in serving]
    hot_any = any(_pool_hot(entry, cfg) for entry in entries)
    rejected_any = any(_pool_rejected(entry) for entry in entries)
    memory_rejected_any = any(_pool_memory_rejected(entry) for entry in entries)
    if not hot_any and not rejected_any and not memory_rejected_any:
        return []

    # pool 扩张失败过的账号当轮不重选，避免连续撞 412。holding 的账号
    # 由 pick_account 自己排除（pool 租约也是 holding）。
    failed_pool_accounts = {
        lease.account
        for lease in leases
        if lease.role == ROLE_POOL and lease.status in (FAILED, LOST) and lease.account
    }
    acc, rows = pick_account(now, cfg, accounts, leases, exclude=failed_pool_accounts)
    if acc is None:
        # 账号已经全部被 active/warm/pool 占满 = 池到自然上限，静默不扩；
        # 还有空闲账号但不可用（冷却/预算/停用）才值得告警。
        occupied = {lease.account for lease in leases if _still_holding(lease)}
        has_idle = any(acc_view.enabled and acc_view.slug not in occupied for acc_view in accounts)
        if not has_idle:
            return []
        return [Alert("pool_no_account", "池负载高但没有可用账号")]
    grant = _granted_window(acc, cfg)
    if grant is None:  # pragma: no cover - pick_account 已过滤预算不足
        return [Alert("pool_no_account", "池负载高但没有可用账号（预算不足）")]
    return [CreateLease(acc.slug, acc.backend, grant[0], ROLE_POOL)]


def _apply_pool(
    out: Plan,
    now: float,
    cfg: RotationConfig,
    accounts: list[AccountView],
    leases: list[LeaseView],
    backend_load: dict[str, dict[str, Any]],
    unreachable: set[str] = frozenset(),
) -> None:
    """在轮转无动作时计算 pool 动作，直接写进 ``out``。"""
    pool = out.pool
    stops = _pool_drain_actions(now, cfg, pool, backend_load)
    if stops:
        out.actions += stops
        out.reason = "pool drain complete"
        return

    if _in_rotation_lead_window(out.active, out.warm, now, cfg):
        out.reason = "pool yield to rotation lead"
        return

    draining = _pool_scale_in(
        now, cfg, out.active, pool, backend_load, accounts, leases, unreachable
    )
    if draining is not None:
        out.actions.append(draining)
        out.reason = "pool scale in"
        return

    scale_out = _pool_scale_out(
        now, cfg, accounts, leases, pool, out.active, backend_load, unreachable
    )
    if scale_out:
        out.actions += scale_out
        out.reason = "pool scale out"
        return
    # 没有 pool 动作时保留轮转给出的 reason（通常是 healthy）。


# ── 滚动用量账本 ────────────────────────────────────────────────────────────


class UsageLedger:
    """按小时桶记录 runtime 实际存活时长；用于 24h/7d 滑动窗口。

    Google 的配额不透明，这里记录的是“我们把 runtime 占了多久”，
    包括 warm-up 和 stop 后未 unassign 的时间。
    """

    def __init__(
        self, buckets: dict[int, float] | None = None, starts: Iterable[float] = ()
    ) -> None:
        self.buckets: dict[int, float] = {int(k): float(v) for k, v in (buckets or {}).items()}
        self.starts: list[float] = [float(x) for x in starts]

    @staticmethod
    def _hour(ts: float) -> int:
        return int(math.floor(ts / 3600.0))

    def record_start(self, now: float) -> None:
        self.starts.append(float(now))

    def record_runtime(self, start: float, end: float) -> None:
        """把 [start, end] 按小时切分累加；用于 lease stop 时结算。"""
        if end <= start:
            return
        h = self._hour(start)
        cur = float(start)
        while cur < end:
            boundary = (h + 1) * 3600.0
            seg_end = min(float(end), boundary)
            self.buckets[h] = self.buckets.get(h, 0.0) + (seg_end - cur)
            cur = seg_end
            h += 1

    def _prune(self, now: float) -> None:
        cutoff7 = now - 7 * 86400.0
        self.buckets = {h: v for h, v in self.buckets.items() if (h + 1) * 3600.0 > cutoff7}
        cutoff1 = now - 86400.0
        self.starts = [s for s in self.starts if s > cutoff1]

    def snapshot(self, now: float) -> Usage:
        self._prune(now)
        cutoff24 = now - 86400.0
        cutoff7 = now - 7 * 86400.0
        # 边界小时按重叠比例分摊；只取整桶会让 24h/7d 预算最多多算一小时。
        h24 = self._window_seconds(cutoff24, now) / 3600.0
        h7 = self._window_seconds(cutoff7, now) / 3600.0
        return Usage(hours_24h=h24, hours_7d=h7, starts_24h=len(self.starts))

    def _window_seconds(self, start: float, end: float) -> float:
        total = 0.0
        for h, seconds in self.buckets.items():
            bstart, bend = h * 3600.0, (h + 1) * 3600.0
            overlap = max(0.0, min(bend, end) - max(bstart, start))
            if overlap:
                total += float(seconds) * overlap / 3600.0
        return total

    def to_dict(self) -> dict[str, Any]:
        return {
            "buckets": {str(k): v for k, v in sorted(self.buckets.items())},
            "starts": list(self.starts),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any] | None) -> UsageLedger:
        d = d or {}
        return cls(buckets=d.get("buckets") or {}, starts=d.get("starts") or ())
