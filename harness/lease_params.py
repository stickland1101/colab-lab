#!/usr/bin/env python3
"""H1 参数层：provider 租约生存参数表 + 滚动危害估计器（只读）。

目标口径是**会话的有效运行**，不是租约存活本身。P3 已用仿真验证：按参数化
的生存/代价派发，有效吞吐 +27%、中断损失降到 1/3。本模块是 H1（参数层）：
把 2026-12-03 日志实测的分段危害种子化成参数表，并把同一套「分段指数生存」
模型做成**纯函数**，供 H2（bridge 广义成本派发）与 H3（双源供给）消费。

本模块只做三件事，均不改变任何现有调度/派发/供给行为：

1. **种子参数表**（``SEED``）：来自 2026-12-03 日志提取的实测值（见各常量
   的出处与样本量注释）；
2. **生存/RUL 纯函数**：``survival_prob`` / ``survival_at`` / ``rul_quantile``，
   按分段指数危害积分，乘账号 frailty；
3. **滚动估计器**（纯函数 ``estimate_params`` + 薄 IO 封装）：从租约日志按
   24h 主窗 + 7d 先验重算分段危害与账号 KM 中位→frailty；regime 突变丢弃
   先验；样本不足保持种子/先验并标 stale。

只读暴露：``refresh_status_file`` 把「当前参数表 + 每活租约 S(30m)/S(2h) 与
RUL 中位」原子写到 ``lease-params.json``（默认状态目录）。它挂独立 10 分钟节奏
（``--loop``）而不是 rotation tick，理由见 ``main`` 与报告：

* rotation 主循环一行不改 → 失败面最小；
* 与 ``lease-health`` 一类「旁路状态文件」风格一致；
* 写文件全包在 try/except 里，异常只记日志、绝不冒泡。

统计口径（写死并测试）：

* 分段边界（分钟）：0–2/2–5/5–10/10–15/15–30/30–60/60–120/120–240/240–720，
  720 分钟以后按最后一段危害平推（尾部）。
* 危害单位：**每分钟**；S(t) = exp(-∫ h·frailty dt)。
* 账号 frailty = 参照中位(全池 KM 中位) / 账号中位；frailty 是**危害倍率**
  （frailty 越大死得越快）。全池参照取「warm+pool 空闲」曲线的 KM 中位。
* 滚动估计器：暴露以分钟计；先验以「等效样本 prior_weight 份、每份活满该段
  名义长度」折成伪暴露/伪死亡（James-Stein 式的暴露加权混合）。
"""

from __future__ import annotations

import json
import math
import os
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

try:  # 复用集中式 env 校验，不新增 SETTINGS 项以免动共享 config 契约。
    import config as _config
except Exception:  # pragma: no cover - 允许脱离包单独 import
    _config = None


# —— 分段边界与种子参数（2026-12-03 日志实测，照抄，勿擅改） ——

#: 分段上界（分钟）。最后一段 240–720 之后按 h[-1] 平推。
BUCKET_EDGES_MIN: tuple[float, ...] = (2.0, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 240.0, 720.0)
#: 各段名义长度（分钟）：2–0、5–2、…、720–240。用于先验伪暴露与文档。
SEGMENT_LENGTHS_MIN: tuple[float, ...] = (2.0, 3.0, 5.0, 5.0, 15.0, 30.0, 60.0, 120.0, 480.0)
NUM_SEGMENTS = len(BUCKET_EDGES_MIN)  # 9

#: Colab 空闲（warm+pool）分段危害，每分钟，n=114（2026-12-03 日志提取）。
COLAB_IDLE_HAZARD: tuple[float, ...] = (
    0.0088, 0.0271, 0.2851, 0.0218, 0.0055, 0.0017, 0.0009, 0.0012, 0.0026,
)
#: Colab 忙碌（active）分段危害，每分钟，n=66（2026-12-03 日志提取）。
COLAB_BUSY_HAZARD: tuple[float, ...] = (
    0.0000, 0.0000, 0.0526, 0.0000, 0.0014, 0.0037, 0.0031, 0.0016, 0.0002,
)
COLAB_IDLE_N = 114
COLAB_BUSY_N = 66

#: Colab 账号 KM 中位存活（分钟，2026-12-03 日志）。frailty 由
#: 参照中位/账号中位换算（见 ``SEED_ACCOUNT_MEDIAN_MIN`` 与 ``_colab_frailty``）。
SEED_ACCOUNT_MEDIAN_MIN: dict[str, float] = {
    "cozzy1147": 93.8,
    "cozzy1149": 49.7,
    "primary": 43.1,
    "cozzy1141": 28.1,
    "cozzy1163": 9.6,
    "cozzy1174": 8.7,
    "cozzy1148": 7.3,
    "cozzy1178": 6.1,
    "cozzy1180": 5.5,
}

#: 占位危害（未实测）：Kaggle 0.0002/min、魔搭 0.001/min。
#: measured=False，敏感性按 ×5 计（见 ``SEED`` 的 sensitivity 字段）。S3 出数
#: 后直接回填这里的 hazard 向量、把 measured 置 True 即可（回填接口即参数表）。
KAGGLE_HAZARD_PLACEHOLDER = 0.0002
MS_HAZARD_PLACEHOLDER = 0.001
PLACEHOLDER_SENSITIVITY_FACTOR = 5.0

#: 建立延迟 τ（秒）。Colab 75；newapi workspace sync 单独字段 240；
#: Kaggle 240；MS-CN 200；MS-AI 132。魔搭「接班延迟中位 53s」记入 notes。
#: ``modelscope`` 为统一键，取标定值 168（H1 复验 V5-2 硬约束 #2）。
SEED_TAU_S: dict[str, float] = {
    "colab": 75.0,
    "colab_newapi_workspace_sync": 240.0,
    "kaggle": 240.0,
    "ms-cn": 200.0,
    "ms-ai": 132.0,
    "modelscope": 168.0,
}
MODELSCOPE_SUCCESSOR_DELAY_MEDIAN_S = 53.0

#: 标定容差（承载标定误差，供 H2/H3 判可接受区间；H1 复验 V5-2 硬约束 #2）。
#: 来源复验 V1-6：中位相对容差 ±16%（idle +16.14% / busy -16.15% 均可接受），
#: 10 分钟死亡率绝对容差 5.4pp（16% 误差传导上界）。
SEED_TOLERANCE: dict[str, float] = {
    "median_rel": 0.16,
    "death_10min_abs": 0.054,
}

#: 会话侧参考（供 H2 RUL 护栏）：有效时长中位 14.5 分钟、p90 35.8；
#: 长会话护栏阈值 45 分钟、S(H)≥0.5。
SEED_SESSION: dict[str, float] = {
    "effective_duration_median_min": 14.5,
    "effective_duration_p90_min": 35.8,
    "long_session_guard_min": 45.0,
    "guard_survival": 0.5,
}

#: 估计器默认口径。
DEFAULT_WINDOW_S = 24 * 3600.0        # 24h 主窗
DEFAULT_PRIOR_DAYS = 7.0              # 7d 先验（含主窗；先验=7d 去掉主窗）
DEFAULT_PRIOR_WEIGHT = 20.0           # 先验等效样本数
DEFAULT_RESET_RATIO = 3.0             # 5–10 段 24h/先验 危害比越界即重置
DEFAULT_MIN_EXPOSURE_S = 60.0 * 60.0  # 暴露 <60 分钟视为样本不足→stale
SPIKE_SEGMENT_INDEX = 2               # 5–10 分钟段（尖峰段）

#: 规范化 provider 名（记录里的 backend 前缀 → 参数表 provider 键）。
PROVIDER_COLAB = "colab"
PROVIDER_KAGGLE = "kaggle"
PROVIDER_MODELSCOPE = "modelscope"
KNOWN_PROVIDERS = (PROVIDER_COLAB, PROVIDER_KAGGLE, PROVIDER_MODELSCOPE)

#: 计划内结束（不算异常死亡，作右删失处理）的 reason 关键字。
PLANNED_REASON_MARKERS: tuple[str, ...] = (
    "planned",
    "stop",
    "shutdown",
    "graceful",
    "intentional",
    "rotation",
    "drain",
    "normal",
    "unassign",
    "expired",
)

STALE_REASON_LOW_EXPOSURE = "low_exposure"


# —— 工具：曲线积分 / 中位 / 单调求解 ——


def _hazard_vector(provider: str, busy: bool, params: dict | None) -> tuple[float, ...]:
    doc = SEED if params is None else params
    prov = (doc.get("providers") or {}).get(provider)
    if not prov:
        prov = (doc.get("providers") or {}).get(PROVIDER_COLAB) or {}
    vec = prov.get("hazard_busy" if busy else "hazard_idle") or prov.get("hazard_idle") or ()
    if len(vec) != NUM_SEGMENTS:  # 容错：补齐到 NUM_SEGMENTS（尾部平推）
        vec = _normalize_vector(vec)
    return tuple(float(x) for x in vec)


def _normalize_vector(vec: Iterable[float]) -> tuple[float, ...]:
    out = [float(x) for x in vec]
    if not out:
        return tuple(0.0 for _ in range(NUM_SEGMENTS))
    last = out[-1]
    while len(out) < NUM_SEGMENTS:
        out.append(last)
    return tuple(out[:NUM_SEGMENTS])


def _frailty(provider: str, account: str | None, params: dict | None) -> float:
    doc = SEED if params is None else params
    if not account:
        return 1.0
    accts = (doc.get("accounts") or {}).get(provider) or {}
    rec = accts.get(account)
    if not rec:
        return 1.0
    try:
        f = float(rec.get("frailty", 1.0))
    except (TypeError, ValueError):
        return 1.0
    return f if f > 0 else 1.0


def _cumulative_hazard_min(
    hazard: tuple[float, ...], start_min: float, end_min: float
) -> float:
    """在 [start_min, end_min) 上对分段常量危害积分（单位：危害·分钟）。"""
    if end_min <= start_min:
        return 0.0
    total = 0.0
    prev = 0.0
    for idx, edge in enumerate(BUCKET_EDGES_MIN):
        lo = max(prev, start_min)
        hi = min(edge, end_min)
        if hi > lo:
            total += hazard[idx] * (hi - lo)
        prev = edge
        if end_min <= edge:
            return total
    # 尾部：[720, +∞) 用最后一段危害平推。
    if end_min > BUCKET_EDGES_MIN[-1]:
        lo = max(BUCKET_EDGES_MIN[-1], start_min)
        if end_min > lo:
            total += hazard[-1] * (end_min - lo)
    return total


def _curve_median_min(hazard: tuple[float, ...], frailty: float = 1.0) -> float | None:
    """从 0 起的 KM 式中位：找 S(t)=0.5 的年龄（分钟）。全零危害→None。"""
    target = math.log(2.0)
    if frailty <= 0:
        frailty = 1.0
    if not any(h > 0 for h in hazard):
        return None
    # 中位几乎总在已知分段内，先扫描有限段，再按尾段解析。
    acc = 0.0
    prev = 0.0
    for idx, edge in enumerate(BUCKET_EDGES_MIN):
        h = hazard[idx] * frailty
        if h > 0 and acc + h * (edge - prev) >= target:
            return prev + (target - acc) / h
        acc += h * (edge - prev)
        prev = edge
    h_tail = hazard[-1] * frailty
    if h_tail <= 0:
        return None
    return BUCKET_EDGES_MIN[-1] + (target - acc) / h_tail


def segment_index(age_min: float) -> int:
    """年龄（分钟）落在第几段（0..NUM_SEGMENTS-1）。"""
    for idx, edge in enumerate(BUCKET_EDGES_MIN):
        if age_min < edge:
            return idx
    return NUM_SEGMENTS - 1


# —— 对外生存 / RUL 纯函数 ——


def survival_at(
    provider: str,
    account: str | None,
    age_s: float,
    busy: bool = False,
    params: dict | None = None,
) -> float:
    """从年龄 0 开始的绝对生存 S(age)（乘账号 frailty）。"""
    hazard = _hazard_vector(provider, busy, params)
    f = _frailty(provider, account, params)
    age_min = max(0.0, float(age_s)) / 60.0
    return math.exp(-f * _cumulative_hazard_min(hazard, 0.0, age_min))


def survival_prob(
    provider: str,
    account: str | None,
    age_s: float,
    busy: bool,
    horizon_s: float,
    params: dict | None = None,
) -> float:
    """已知活到 age 后，再活过 horizon 的概率（残存生存，乘 frailty）。

    S(age+horizon)/S(age) = exp(-frailty·∫_{age}^{age+horizon} h dt)。
    """
    hazard = _hazard_vector(provider, busy, params)
    f = _frailty(provider, account, params)
    a = max(0.0, float(age_s))
    b = a + max(0.0, float(horizon_s))
    return math.exp(-f * _cumulative_hazard_min(hazard, a / 60.0, b / 60.0))


def rul_quantile(
    provider: str,
    account: str | None,
    age_s: float,
    busy: bool,
    q: float,
    params: dict | None = None,
) -> float | None:
    """剩余有用寿命（秒）的 q 分位：P(剩余生存 ≥ r) = q。

    数值求解 frailty·∫_{age}^{age+r} h dt = -ln(q)。q=0.5 与 KM 中位折算一致。
    边界：q<=0 返回 None（无穷）；q>=1 返回 0.0；整条曲线全零危害返回 None。
    """
    if q <= 0:
        return None
    if q >= 1:
        return 0.0
    hazard = _hazard_vector(provider, busy, params)
    f = _frailty(provider, account, params)
    if not any(h > 0 for h in hazard):
        return None
    target = -math.log(q)  # 需要的累积危害（已含 target，不含 frailty）
    age_min = max(0.0, float(age_s)) / 60.0
    # 单调不减：先在小范围内找上界，再二分。尾段危害 >0 保证有解。
    lo, hi = 0.0, 1.0
    for _ in range(60):
        hz = f * _cumulative_hazard_min(hazard, age_min, age_min + hi)
        if hz >= target:
            break
        hi *= 2.0
        if hi > 1e9:  # ~1900 年，视作无穷
            return None
    else:  # pragma: no cover - 上面的 break/return 覆盖
        return None
    for _ in range(80):
        mid = 0.5 * (lo + hi)
        hz = f * _cumulative_hazard_min(hazard, age_min, age_min + mid)
        if hz < target:
            lo = mid
        else:
            hi = mid
    return hi * 60.0


def reference_median_min(provider: str, params: dict | None = None) -> float | None:
    doc = SEED if params is None else params
    return (doc.get("reference_median_min") or {}).get(provider)


def account_frailty(provider: str, account: str | None, params: dict | None = None) -> float:
    return _frailty(provider, account, params)


# —— 种子参数表构造 ——


def _colab_reference_median() -> float:
    med = _curve_median_min(COLAB_IDLE_HAZARD, 1.0)
    # 空闲曲线（warm+pool，n=114）全零尾段不为零，必有中位。
    assert med is not None
    return med


def _placeholder_vector(rate: float) -> tuple[float, ...]:
    return tuple(rate for _ in range(NUM_SEGMENTS))


def _build_seed() -> dict[str, Any]:
    ref_colab = _colab_reference_median()
    colab_accounts: dict[str, dict[str, Any]] = {}
    for slug, med in SEED_ACCOUNT_MEDIAN_MIN.items():
        colab_accounts[slug] = {
            "median_min": med,
            # frailty = 参照中位 / 账号中位（危害倍率；越大死得越快）。
            "frailty": round(ref_colab / med, 6),
            "measured": True,
        }
    providers = {
        PROVIDER_COLAB: {
            "hazard_idle": list(COLAB_IDLE_HAZARD),
            "hazard_busy": list(COLAB_BUSY_HAZARD),
            "n_idle": COLAB_IDLE_N,
            "n_busy": COLAB_BUSY_N,
            "measured": True,
            "sensitivity": None,
            "source": "2026-12-03 日志提取（KM 分段危害，n_idle=114/n_busy=66）",
        },
        PROVIDER_KAGGLE: {
            "hazard_idle": list(_placeholder_vector(KAGGLE_HAZARD_PLACEHOLDER)),
            "hazard_busy": list(_placeholder_vector(KAGGLE_HAZARD_PLACEHOLDER)),
            "n_idle": 0,
            "n_busy": 0,
            # 硬约束 #2：Kaggle 供给上限/并发/死亡计数（H1 复验 V5-2）。
            "cap_h": 12,
            "concurrency": 3,
            "deaths": 0,
            "measured": False,
            "sensitivity": {
                "factor": PLACEHOLDER_SENSITIVITY_FACTOR,
                "note": "占位未实测；敏感性按危害×5 复核，S3 出数后回填",
            },
            "source": "占位（未实测），S3 回填",
        },
        PROVIDER_MODELSCOPE: {
            "hazard_idle": list(_placeholder_vector(MS_HAZARD_PLACEHOLDER)),
            "hazard_busy": list(_placeholder_vector(MS_HAZARD_PLACEHOLDER)),
            "n_idle": 0,
            "n_busy": 0,
            "measured": False,
            "sensitivity": {
                "factor": PLACEHOLDER_SENSITIVITY_FACTOR,
                "note": "占位未实测；敏感性按危害×5 复核，S3 出数后回填",
            },
            "source": "占位（未实测），S3 回填",
        },
    }
    return {
        "version": 1,
        "updated_at": "2026-12-03T00:00:00Z",
        "source": {
            "text": "2026-12-03 日志提取 seed",
            "tolerance": dict(SEED_TOLERANCE),
        },
        "bucket_edges_min": list(BUCKET_EDGES_MIN),
        "segment_lengths_min": list(SEGMENT_LENGTHS_MIN),
        "providers": providers,
        "accounts": {PROVIDER_COLAB: colab_accounts},
        "reference_median_min": {PROVIDER_COLAB: round(ref_colab, 6)},
        "tau_s": dict(SEED_TAU_S),
        "session": dict(SEED_SESSION),
        "notes": {
            "modelscope_successor_delay_median_s": MODELSCOPE_SUCCESSOR_DELAY_MEDIAN_S,
            "frailty_formula": "frailty = reference_median_min / account_median_min",
            "reference_median_source": "Colab warm+pool 空闲曲线 KM 中位（n=114）",
        },
    }


#: 模块级种子参数表（构造一次）。估计器以它为默认早退/样本不足兜底。
SEED: dict[str, Any] = _build_seed()


# —— 滚动估计器（纯函数） ——


@dataclass
class LeaseRecord:
    """规范化的一条租约寿命观测。

    * ``start``/``end``：unix 秒；``end`` 对删失（仍活）取观测截止时刻。
    * ``died``：True=异常死亡（贡献死亡数）；False=右删失/计划内结束（只贡献暴露）。
    * ``busy``：活跃（serving/active）区间；False=空闲（warm/pool）。
    """

    provider: str
    account: str
    start: float
    end: float
    died: bool = False
    busy: bool = False
    source: str = field(default="", compare=False)


def normalize_provider(name: str) -> str:
    """把 backend/文件名归一到参数表 provider 键。"""
    n = (name or "").lower()
    if n.startswith("colab"):
        return PROVIDER_COLAB
    if n.startswith("kaggle"):
        return PROVIDER_KAGGLE
    if n.startswith("ms") or n.startswith("modelscope"):
        return PROVIDER_MODELSCOPE
    return PROVIDER_COLAB


def _is_planned(reason: str | None) -> bool:
    r = (reason or "").lower()
    # 'abnormal'（1006 abnormal closure）含子串 'normal'，不能误判成计划内。
    if "abnormal" in r:
        return False
    return any(marker in r for marker in PLANNED_REASON_MARKERS)


@dataclass
class _BucketStats:
    exposure_min: list[float] = field(default_factory=lambda: [0.0] * NUM_SEGMENTS)
    deaths: list[int] = field(default_factory=lambda: [0] * NUM_SEGMENTS)

    def add(self, length_min: float, died: bool) -> None:
        if length_min <= 0:
            return
        prev = 0.0
        for idx, edge in enumerate(BUCKET_EDGES_MIN):
            hi = min(length_min, edge)
            if hi > prev:
                self.exposure_min[idx] += hi - prev
            prev = edge
            if length_min <= edge:
                break
        if length_min > BUCKET_EDGES_MIN[-1]:
            self.exposure_min[-1] += length_min - BUCKET_EDGES_MIN[-1]
        if died:
            self.deaths[segment_index(length_min)] += 1

    def total_exposure_s(self) -> float:
        return sum(self.exposure_min) * 60.0

    def total_deaths(self) -> int:
        return sum(self.deaths)


def km_median_min(durations_min: list[float], events: list[bool]) -> float | None:
    """Kaplan–Meier 中位（分钟）。``events`` True=死亡，False=删失。"""
    if not durations_min:
        return None
    pairs = sorted(zip(durations_min, events))
    n = len(pairs)
    at_risk = n
    surv = 1.0
    i = 0
    while i < n:
        t = pairs[i][0]
        deaths = 0
        censored = 0
        while i < n and pairs[i][0] == t:
            if pairs[i][1]:
                deaths += 1
            else:
                censored += 1
            i += 1
        if at_risk > 0 and deaths > 0:
            surv *= 1.0 - deaths / at_risk
        if surv <= 0.5:
            return t
        at_risk -= deaths + censored
    return None


def _blend_hazard(
    primary: _BucketStats,
    prior: _BucketStats,
    seed_vec: tuple[float, ...],
    *,
    prior_weight: float,
    reset: bool,
    stale: bool,
) -> list[float]:
    out: list[float] = []
    for idx in range(NUM_SEGMENTS):
        e_p = primary.exposure_min[idx]
        d_p = primary.deaths[idx]
        e_q = prior.exposure_min[idx]
        d_q = prior.deaths[idx]
        h_prior = (d_q / e_q) if e_q > 0 else seed_vec[idx]
        if stale or reset:
            # stale：样本不足保持种子/先验；reset：只用 24h 主窗。
            if reset and not stale and e_p > 0:
                out.append(d_p / e_p)
            elif e_q > 0:
                out.append(h_prior)
            else:
                out.append(seed_vec[idx])
            continue
        # 暴露加权混合：先验折成 prior_weight 份、每份活满该段名义长度的伪暴露。
        w = prior_weight * SEGMENT_LENGTHS_MIN[idx]
        if e_p + w <= 0:
            out.append(h_prior)
        else:
            out.append((d_p + w * h_prior) / (e_p + w))
    return out


def _regime_ratio(primary: _BucketStats, prior: _BucketStats) -> float | None:
    """5–10 段 24h/先验 危害比。任一侧无暴露→None；先验危害为 0 视作 ∞/0 突变。"""
    e_p = primary.exposure_min[SPIKE_SEGMENT_INDEX]
    e_q = prior.exposure_min[SPIKE_SEGMENT_INDEX]
    if e_p <= 0 or e_q <= 0:
        return None
    h24 = primary.deaths[SPIKE_SEGMENT_INDEX] / e_p
    h7 = prior.deaths[SPIKE_SEGMENT_INDEX] / e_q
    if h7 <= 0:
        return math.inf if h24 > 0 else None
    return h24 / h7


def _account_medians(
    records: list[LeaseRecord], provider: str
) -> tuple[float | None, dict[str, float | None], int]:
    """返回 (全池 KM 中位, {账号: KM 中位}, 全池死亡样本数)。"""
    pool_d: list[float] = []
    pool_e: list[bool] = []
    per_acct: dict[str, tuple[list[float], list[bool]]] = {}
    deaths = 0
    for rec in records:
        if rec.provider != provider:
            continue
        length = (rec.end - rec.start) / 60.0
        if length <= 0:
            continue
        pool_d.append(length)
        pool_e.append(rec.died)
        if rec.died:
            deaths += 1
        if rec.account:
            d, e = per_acct.setdefault(rec.account, ([], []))
            d.append(length)
            e.append(rec.died)
    pool_median = km_median_min(pool_d, pool_e)
    acct_medians: dict[str, float | None] = {}
    for acct, (d, e) in per_acct.items():
        acct_medians[acct] = km_median_min(d, e)
    return pool_median, acct_medians, deaths


def estimate_params(
    records: Iterable[LeaseRecord],
    *,
    now: float,
    seed: dict | None = None,
    window_s: float = DEFAULT_WINDOW_S,
    prior_days: float = DEFAULT_PRIOR_DAYS,
    prior_weight: float = DEFAULT_PRIOR_WEIGHT,
    reset_ratio: float = DEFAULT_RESET_RATIO,
    min_exposure_s: float = DEFAULT_MIN_EXPOSURE_S,
) -> dict[str, Any]:
    """从寿命观测重算参数表（纯函数；不碰 IO）。返回与 ``SEED`` 同构的 dict。

    判据：
    * 主窗 = 观测终点落在 (now-window_s, now]；先验 = 落在 (now-7d, now-24h]；
      更早丢弃。
    * regime 突变：5–10 段 24h/先验 危害比 >reset_ratio 或 <1/reset_ratio → 丢弃先验。
    * 样本不足：某 (provider, busy) 主窗总暴露 <min_exposure_s → stale，保持种子/先验。
    """
    seed = SEED if seed is None else seed
    recs = list(records)
    primary_from = now - window_s
    prior_from = now - prior_days * 86400.0

    # 按 (provider, busy) 累计主窗/先验暴露与死亡。
    stats: dict[tuple[str, bool], dict[str, _BucketStats]] = {}
    record_counts: dict[tuple[str, bool], int] = {}
    windowed: list[LeaseRecord] = []

    def _slot(provider: str, busy: bool) -> dict[str, _BucketStats]:
        s = stats.get((provider, busy))
        if s is None:
            s = {"primary": _BucketStats(), "prior": _BucketStats()}
            stats[(provider, busy)] = s
        return s

    for rec in recs:
        end = float(rec.end)
        if end <= prior_from or end > now:
            continue
        length_min = (end - float(rec.start)) / 60.0
        if length_min <= 0:
            continue
        windowed.append(rec)
        key = (rec.provider, bool(rec.busy))
        record_counts[key] = record_counts.get(key, 0) + 1
        slot = _slot(rec.provider, bool(rec.busy))
        if end > primary_from:
            slot["primary"].add(length_min, bool(rec.died))
        else:
            slot["prior"].add(length_min, bool(rec.died))

    out_seed_providers = (seed.get("providers") or {})
    providers: dict[str, Any] = {}
    stale_providers: list[str] = []

    for provider in KNOWN_PROVIDERS:
        seed_prov = out_seed_providers.get(provider) or {}
        prov_out: dict[str, Any] = {"source": "rolling-estimator", "measured": True}
        prov_out["sensitivity"] = seed_prov.get("sensitivity")
        for busy, key_h, key_e, key_d, key_reset in (
            (False, "hazard_idle", "exposure_min_idle", "deaths_idle", "reset_idle"),
            (True, "hazard_busy", "exposure_min_busy", "deaths_busy", "reset_busy"),
        ):
            seed_vec = _normalize_vector(
                seed_prov.get("hazard_busy" if busy else "hazard_idle") or ()
            )
            slot = stats.get((provider, busy))
            if slot is None:
                slot = {"primary": _BucketStats(), "prior": _BucketStats()}
            primary, prior = slot["primary"], slot["prior"]
            total_primary_s = primary.total_exposure_s()
            stale = total_primary_s < min_exposure_s
            ratio = _regime_ratio(primary, prior)
            reset = ratio is not None and (ratio > reset_ratio or ratio < 1.0 / reset_ratio)
            vector = _blend_hazard(
                primary,
                prior,
                seed_vec,
                prior_weight=prior_weight,
                reset=reset,
                stale=stale,
            )
            prov_out[key_h] = [round(x, 8) for x in vector]
            prov_out[key_e] = round(total_primary_s / 60.0, 3)
            prov_out[key_d] = primary.total_deaths()
            prov_out[key_reset] = bool(reset)
            prov_out.setdefault("n_records", {})["busy" if busy else "idle"] = record_counts.get(
                (provider, busy), 0
            )
            if stale:
                prov_out["measured"] = False
                prov_out.setdefault("stale_flags", {})[key_h] = STALE_REASON_LOW_EXPOSURE
                stale_providers.append(f"{provider}:{'busy' if busy else 'idle'}")
        providers[provider] = prov_out

    # 账号 frailty：全池 KM 中位为参照；账号中位有足够样本才覆盖，否则保种子。
    seed_accounts = seed.get("accounts") or {}
    accounts: dict[str, Any] = {}
    reference_median: dict[str, float | None] = {}
    for provider in KNOWN_PROVIDERS:
        pool_median, acct_medians, pool_deaths = _account_medians(windowed, provider)
        seed_ref = (seed.get("reference_median_min") or {}).get(provider)
        # 参照中位：用 7d 全池 KM 中位；样本不足回落到种子参照。
        ref = pool_median if (pool_median and pool_deaths >= 3) else seed_ref
        reference_median[provider] = round(ref, 6) if ref else ref
        seed_provider_accounts = (seed_accounts.get(provider) or {})
        acct_out: dict[str, Any] = {}
        for slug, seed_rec in seed_provider_accounts.items():
            rec = dict(seed_rec)
            med = rec.get("median_min")
            # 参照中位若随滚动更新，种子账号 frailty 相应重标（保持 ref=median·frailty）。
            if ref and isinstance(med, (int, float)) and med > 0:
                rec["frailty"] = round(ref / med, 6)
            acct_out[slug] = rec
        # 用实测账号中位覆盖（需中位可得且与该 provider 参照可比）。
        if ref:
            for acct, med in acct_medians.items():
                if med and med > 0:
                    acct_out[acct] = {
                        "median_min": round(med, 6),
                        "frailty": round(ref / med, 6),
                        "measured": True,
                    }
        accounts[provider] = acct_out

    return {
        "version": seed.get("version", 1),
        "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
        "source": "rolling-estimator",
        "bucket_edges_min": list(BUCKET_EDGES_MIN),
        "segment_lengths_min": list(SEGMENT_LENGTHS_MIN),
        "providers": providers,
        "accounts": accounts,
        "reference_median_min": reference_median,
        "tau_s": dict(seed.get("tau_s") or SEED_TAU_S),
        "session": dict(seed.get("session") or SEED_SESSION),
        "notes": dict(seed.get("notes") or {}),
        "meta": {
            "now": now,
            "window_s": window_s,
            "prior_days": prior_days,
            "prior_weight": prior_weight,
            "reset_ratio": reset_ratio,
            "min_exposure_s": min_exposure_s,
            "stale": stale_providers,
        },
    }


# —— 薄 IO 封装：读租约日志 → LeaseRecord ——


def _lease_rows(doc: Any) -> list[dict]:
    """容错地取 ``leases``：colab/kaggle 发布视图是 list，internal state 是 dict。"""
    if not isinstance(doc, dict):
        return []
    leases = doc.get("leases")
    if isinstance(leases, list):
        return [r for r in leases if isinstance(r, dict)]
    if isinstance(leases, dict):
        return [r for r in leases.values() if isinstance(r, dict)]
    return []


def _row_start(row: dict) -> float:
    for key in ("started", "created", "start", "updated"):
        val = row.get(key)
        if isinstance(val, (int, float)) and val > 0:
            return float(val)
    return 0.0


def _row_status(row: dict) -> str:
    return str(row.get("status") or "").lower()


def _row_busy(row: dict) -> bool:
    return _row_status(row) in ("active", "serving", "busy", "running")


def _row_end_and_died(row: dict, now: float) -> tuple[float, bool]:
    """返回 (观测终点, 是否异常死亡)。"""
    status = _row_status(row)
    reason = str(row.get("lost_reason") or row.get("reason") or "")
    terminal = status in ("lost", "failed", "stopped", "stopping", "expired")
    if not terminal and not reason:
        return now, False  # 仍活 → 右删失到 now
    end = 0.0
    for key in ("finished", "updated", "expires_at"):
        val = row.get(key)
        if isinstance(val, (int, float)) and val > 0:
            end = float(val)
            break
    if end <= 0:
        end = now
    if end > now:
        end = now
    died = (status in ("lost", "failed")) and not _is_planned(reason)
    return end, died


def records_from_doc(
    doc: Any, provider: str, *, now: float, source: str = ""
) -> list[LeaseRecord]:
    recs: list[LeaseRecord] = []
    for row in _lease_rows(doc):
        start = _row_start(row)
        if start <= 0 or start > now:
            continue
        end, died = _row_end_and_died(row, now)
        if end <= start:
            continue
        recs.append(
            LeaseRecord(
                provider=normalize_provider(row.get("backend") or provider),
                account=str(row.get("account") or ""),
                start=start,
                end=end,
                died=died,
                busy=_row_busy(row),
                source=source,
            )
        )
    return recs


def records_from_events(
    lines: Iterable[dict], *, now: float, backend_account: dict[str, str] | None = None
) -> list[LeaseRecord]:
    """relay 死亡事件 → 寿命观测（uptime_s 即寿命；计划内不算死亡）。"""
    backend_account = backend_account or {}
    recs: list[LeaseRecord] = []
    for line in lines:
        if not isinstance(line, dict):
            continue
        dead_at = line.get("dead_at_unix")
        uptime = line.get("uptime_s")
        if not isinstance(dead_at, (int, float)) or not isinstance(uptime, (int, float)):
            continue
        dead_at = float(dead_at)
        uptime = float(uptime)
        if dead_at <= 0 or uptime <= 0 or dead_at > now:
            continue
        name = str(line.get("name") or "")
        reason = str(line.get("reason") or "")
        recs.append(
            LeaseRecord(
                provider=normalize_provider(name),
                account=backend_account.get(name, ""),
                start=dead_at - uptime,
                end=dead_at,
                died=not _is_planned(reason),
                busy=False,  # relay 死亡多为基础设施/空闲，按空闲归类
                source="executor-events.jsonl",
            )
        )
    return recs


def default_paths() -> dict[str, Path]:
    """默认读哪些文件（状态/配置目录，均可用环境变量覆盖）。"""
    home = Path.home()

    def _env(name: str, default: Path) -> Path:
        raw = os.environ.get(name)
        return Path(raw).expanduser() if raw else default

    return {
        "colab_lease": _env(
            "COLAB_LEASE_STATE_FILE", home / ".config" / "bridge" / "colab-lease.json"
        ),
        "kaggle_lease": _env(
            "KAGGLE_LEASE_FILE", home / ".config" / "bridge" / "kaggle-lease.json"
        ),
        "modelscope_state": _env(
            "MODELSCOPE_LEASE_STATE",
            _state_dir() / "modelscope-lease-state.json",
        ),
        "executor_events": _env(
            "COLAB_EXECUTOR_EVENTS_PATH",
            home / ".local" / "state" / "bridge" / "executor-events.jsonl",
        ),
    }


def _state_dir() -> Path:
    if _config is not None:
        try:
            return _config.state_dir()
        except Exception:  # pragma: no cover
            pass
    return Path.home() / ".local" / "state" / "colab-lab"


def default_out_path() -> Path:
    raw = os.environ.get("COLAB_LEASE_PARAMS_FILE")
    if raw:
        return Path(raw).expanduser()
    return _state_dir() / "lease-params.json"


def _read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def _read_jsonl(path: Path) -> list[dict]:
    out: list[dict] = []
    try:
        text = path.read_text()
    except OSError:
        return out
    for raw in text.splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except ValueError:
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def load_records(
    paths: dict[str, Path] | None = None, *, now: float | None = None
) -> list[LeaseRecord]:
    """读全部租约日志，合成规范化寿命观测（跨文件去重靠 (provider,start,end)）。"""
    now = time.time() if now is None else now
    paths = default_paths() if paths is None else paths
    recs: list[LeaseRecord] = []

    colab_doc = _read_json(paths["colab_lease"])
    kaggle_doc = _read_json(paths["kaggle_lease"])
    ms_doc = _read_json(paths["modelscope_state"])

    recs += records_from_doc(colab_doc, PROVIDER_COLAB, now=now, source="colab-lease.json")
    recs += records_from_doc(kaggle_doc, PROVIDER_KAGGLE, now=now, source="kaggle-lease.json")
    recs += records_from_doc(
        ms_doc, PROVIDER_MODELSCOPE, now=now, source="modelscope-lease-state.json"
    )

    # backend → account 映射，供事件补账号。
    backend_account: dict[str, str] = {}
    for doc in (colab_doc, kaggle_doc, ms_doc):
        for row in _lease_rows(doc):
            name = row.get("backend") or row.get("name")
            acct = row.get("account")
            if name and acct:
                backend_account[str(name)] = str(acct)
    recs += records_from_events(
        _read_jsonl(paths["executor_events"]), now=now, backend_account=backend_account
    )

    # 去重（同一寿命可能既在租约行又出现在事件里）。
    seen: set[tuple[str, int, int]] = set()
    uniq: list[LeaseRecord] = []
    for rec in recs:
        key = (rec.provider, int(rec.start), int(rec.end))
        if key in seen:
            continue
        seen.add(key)
        uniq.append(rec)
    return uniq


def active_lease_rows(paths: dict[str, Path] | None = None) -> list[dict]:
    """当前活租约（用于暴露 S(30m)/S(2h)/RUL）。"""
    paths = default_paths() if paths is None else paths
    out: list[dict] = []
    for key, provider in (
        ("colab_lease", PROVIDER_COLAB),
        ("kaggle_lease", PROVIDER_KAGGLE),
        ("modelscope_state", PROVIDER_MODELSCOPE),
    ):
        for row in _lease_rows(_read_json(paths[key])):
            status = _row_status(row)
            if status in ("lost", "failed", "stopped", "stopping", "expired"):
                continue
            start = _row_start(row)
            if start <= 0:
                continue
            out.append(
                {
                    "provider": normalize_provider(row.get("backend") or provider),
                    "account": str(row.get("account") or ""),
                    "backend": str(row.get("backend") or ""),
                    "id": str(row.get("id") or ""),
                    "status": status,
                    "start": start,
                    "busy": _row_busy(row),
                }
            )
    return out


def lease_exposures(params: dict, now: float, paths: dict[str, Path] | None = None) -> list[dict]:
    """为每活租约算 age + S(30m)/S(2h) 残存 + RUL 中位（只读）。"""
    out: list[dict] = []
    for row in active_lease_rows(paths):
        age_s = max(0.0, now - float(row["start"]))
        prov, acct, busy = row["provider"], row["account"], bool(row["busy"])
        rul_med = rul_quantile(prov, acct, age_s, busy, 0.5, params)
        out.append(
            {
                "provider": prov,
                "account": acct,
                "backend": row["backend"],
                "id": row["id"],
                "status": row["status"],
                "age_s": round(age_s, 1),
                "busy": busy,
                "S_30m": round(survival_prob(prov, acct, age_s, busy, 1800.0, params), 6),
                "S_2h": round(survival_prob(prov, acct, age_s, busy, 7200.0, params), 6),
                "rul_median_s": None if rul_med is None else round(rul_med, 1),
            }
        )
    return out


def _atomic_write_json(path: Path, doc: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(doc, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
    os.replace(tmp, path)


def refresh_status_file(
    out_path: Path | None = None,
    *,
    paths: dict[str, Path] | None = None,
    now: float | None = None,
    use_seed: bool = False,
) -> dict:
    """重算参数表 + 每活租约暴露，原子写 ``lease-params.json``。返回写入的 doc。

    ``use_seed=True`` 时不跑估计器，直接回放种子（无日志环境下的安全路径）。
    """
    now = time.time() if now is None else now
    paths = default_paths() if paths is None else paths
    out_path = default_out_path() if out_path is None else out_path
    if use_seed:
        params = json.loads(json.dumps(SEED))
    else:
        params = estimate_params(load_records(paths, now=now), now=now)
    doc = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
        "now": now,
        "params": params,
        "leases": lease_exposures(params, now, paths),
    }
    _atomic_write_json(out_path, doc)
    return doc


# —— CLI ——


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="H1 lease 参数表：只读暴露 + 滚动估计器")
    parser.add_argument("--once", action="store_true", help="重算一次并写状态文件（默认）")
    parser.add_argument("--loop", action="store_true", help="独立节奏循环写状态文件")
    parser.add_argument(
        "--interval",
        type=float,
        default=_interval_default(),
        help="--loop 的刷新间隔秒（默认 600=10 分钟）",
    )
    parser.add_argument("--use-seed", action="store_true", help="不估计，直接回放种子")
    parser.add_argument("--out", default="", help="输出状态文件（默认 lease-params.json）")
    parser.add_argument("--print", dest="print_doc", action="store_true", help="同时打印 JSON")
    args = parser.parse_args(argv)

    out_path = Path(args.out).expanduser() if args.out else default_out_path()

    def _tick() -> None:
        # 异常隔离：写状态文件失败只记日志，绝不冒泡/影响主循环。
        try:
            doc = refresh_status_file(out_path, use_seed=args.use_seed)
            if args.print_doc:
                print(json.dumps(doc, ensure_ascii=False))
            print(
                f"[lease-params] wrote {out_path} leases={len(doc['leases'])}",
                file=sys.stderr,
            )
        except Exception as exc:  # noqa: BLE001 - 只读旁路，必须吞异常
            print(f"[lease-params] refresh failed: {exc}", file=sys.stderr)

    if args.loop:
        interval = max(30.0, float(args.interval))
        while True:
            _tick()
            try:
                time.sleep(interval)
            except KeyboardInterrupt:
                return 0
    _tick()
    return 0


def _interval_default() -> float:
    if _config is not None:
        try:
            return _config.env_float("COLAB_LEASE_PARAMS_INTERVAL_S", 600.0, min=30.0)
        except Exception:  # pragma: no cover
            pass
    raw = os.environ.get("COLAB_LEASE_PARAMS_INTERVAL_S")
    try:
        return float(raw) if raw else 600.0
    except ValueError:
        return 600.0


if __name__ == "__main__":
    raise SystemExit(main())
