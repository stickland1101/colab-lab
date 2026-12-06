#!/usr/bin/env python3
"""租约危害估计器：分段指数 MLE + 账号脆弱性收缩 + 双窗先验。

规格（租约调度数学建模报告，2026-12-03）::

    h_i(t) = h0[seg(年龄)] · exp(β1·Idle + β2·load + β3·n_sessions
                                + β4·starts24 + u_a)

* 年龄分段：0-2m / 2-5m / 5-10m / 10-30m / 30m+；
* 输出：``p_survive(5m/15m/60m)`` 与 ``E[RUL]``（剩余可用寿命）；
* 双窗估计：24h 主窗 + 7d 先验收缩；
* 删失：``lost`` 是事件（死亡），``stopped`` 是删失（计划内轮转）。

实现只用标准库（仓库 runtime 依赖是 stdlib-first）。数值优化用带回溯线搜索
的梯度上升：分段指数模型的对数似然对 ``log h0`` 与 ``β`` 是凹函数，梯度
有闭式，不需要 scipy/numpy。

本模块只做数学与数据适配，不碰网络、不碰控制面、不写线上状态。
"""

from __future__ import annotations

import json
import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

# ── 年龄分段 ────────────────────────────────────────────────────────────────

#: 分段右端点（秒）；最后一段到 +∞。
SEGMENT_ENDS: tuple[float, ...] = (120.0, 300.0, 600.0, 1800.0, math.inf)
SEGMENT_LABELS: tuple[str, ...] = ("0-2m", "2-5m", "5-10m", "10-30m", "30m+")
N_SEGMENTS: int = len(SEGMENT_ENDS)

#: 协变量顺序，与报告公式一致。
COVARIATES: tuple[str, ...] = ("idle", "load", "n_sessions", "starts24")

#: 事件状态：lost 是事件，stopped 是删失（与 rotation/executor_lease 一致）。
#: failed 是 Initialize/bring-up 失败，属于“启动失败”而不是“租约死亡”，
#: 单独建模（见 hazard_replay 的 init_fail_rate），不进寿命风险集。
EVENT_STATUSES = frozenset({"lost"})
CENSOR_STATUSES = frozenset({"stopped"})
IGNORED_STATUSES = frozenset({"failed"})


class CovariateInputError(ValueError):
    """协变量入参非法（缺失 / 非数值 / 非有限 / 维度不符）时抛出。

    ``NaN`` 表示“不知道”，不是“必活”：绝不能静默夹成 0 后返回 ``p=1.0``。
    本异常是 ``ValueError`` 子类，调用方原有的 ``except ValueError`` 仍然有效。
    """


#: 经验域（含端点），顺序与 ``COVARIATES`` 对齐。越界钳制到边界并在
#: ``Prediction.clamped`` 登记，不做外推。
COVARIATE_BOUNDS: tuple[tuple[float, float], ...] = (
    (0.0, 1.0),  # idle
    (0.0, 4.0),  # load
    (0.0, 16.0),  # n_sessions
    (0.0, math.inf),  # starts24（无上界）
)


def segment_index(age_s: float) -> int:
    """年龄（秒）→ 分段下标；负年龄按 0 处理。"""
    age = max(0.0, float(age_s))
    for i, end in enumerate(SEGMENT_ENDS):
        if age < end:
            return i
    return N_SEGMENTS - 1


def segment_bounds(index: int) -> tuple[float, float]:
    """分段下标 → (起点, 终点)，终点可能是 ``inf``。"""
    lo = 0.0 if index == 0 else SEGMENT_ENDS[index - 1]
    return lo, SEGMENT_ENDS[index]


# ── 观测 ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class LeaseObservation:
    """一条租约生命周期观测。

    ``duration_s`` 是观测到的随访时长（从 runtime 创建/启动算起）；
    ``event=True`` 表示 ``lost``（死亡事件），``False`` 表示 ``stopped``
    （计划内轮转，删失）。协变量取租约启动时的值。
    """

    account: str
    duration_s: float
    event: bool
    idle: float = 0.0
    load: float = 0.0
    n_sessions: float = 0.0
    starts24: float = 0.0
    started_at: float = 0.0
    backend: str = ""
    #: 该行缺失/非法的协变量列名（``COVARIATES`` 子集）；拟合时用列均值代入。
    missing_covariates: tuple[str, ...] = ()

    @property
    def covariates(self) -> tuple[float, float, float, float]:
        return (self.idle, self.load, self.n_sessions, self.starts24)

    def covariates_with(self, means: Sequence[float]) -> tuple[float, ...]:
        """缺失列用 ``means``（训练集列均值）代入后的协变量。

        无缺失时返回与 ``covariates`` 逐位相同的值（正常路径不变）。
        """
        out: list[float] = []
        for i, name in enumerate(COVARIATES):
            value = float(self.covariates[i])
            if name in self.missing_covariates:
                value = float(means[i])
            out.append(value)
        return tuple(out)


def observation_from_row(row: dict[str, Any]) -> LeaseObservation | None:
    """把一行 JSONL 转成观测；字段不全/非法时返回 None（坏行不崩溃）。"""
    status = str(row.get("status") or "").lower()
    duration = row.get("duration_s")
    if duration is None:
        start = row.get("started_at", row.get("start"))
        end = row.get("ended_at", row.get("end", row.get("finished")))
        if _finite(start) and _finite(end):
            duration = float(end) - float(start)
    if not _finite(duration) or float(duration) <= 0.0:
        return None
    if status in IGNORED_STATUSES:
        # 启动失败没有“租约寿命”，混进 0-2m 段会把早死危害抬虚高。
        return None
    if status in EVENT_STATUSES:
        event = True
    elif status in CENSOR_STATUSES:
        event = False
    else:
        flag = row.get("event")
        if isinstance(flag, bool):
            event = flag
        else:
            return None
    account = str(row.get("account") or row.get("slug") or row.get("name") or "")
    if not account:
        return None
    raw_covariates = {
        "idle": row.get("idle"),
        "load": row.get("load", row.get("load1")),
        "n_sessions": row.get("n_sessions", row.get("sessions")),
        "starts24": row.get("starts24", row.get("starts_24h")),
    }
    values: dict[str, float] = {}
    missing: list[str] = []
    for name in COVARIATES:
        value = _num_or_none(raw_covariates[name])
        if value is None:
            # 缺数据不能静默当 0（全 0 是最乐观读数）；登记缺失，拟合时用列均值。
            missing.append(name)
            value = 0.0
        values[name] = value
    return LeaseObservation(
        account=account,
        duration_s=float(duration),
        event=event,
        idle=values["idle"],
        load=values["load"],
        n_sessions=values["n_sessions"],
        starts24=values["starts24"],
        started_at=_num(row.get("started_at", row.get("at"))),
        backend=str(row.get("backend") or ""),
        missing_covariates=tuple(missing),
    )


def _num_or_none(value: Any) -> float | None:
    """有限数值 → float；缺失/非法/布尔 → ``None``（用于登记缺失）。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        x = float(value)
        return x if math.isfinite(x) else None
    return None


def _num(value: Any) -> float:
    if isinstance(value, bool) or value is None:
        return 0.0
    if isinstance(value, (int, float)):
        return float(value) if math.isfinite(float(value)) else 0.0
    return 0.0


def _finite(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def _checked_covariates(covariates: Sequence[float]) -> tuple[float, ...]:
    """严格校验维度/类型/有限性；**不**改变域内数值。

    低层数学函数只做这一层检查（低层不管经验域，越界钳制由 ``predict`` 做），
    这与段1统一口径一致：非法入参显式报错，不再静默夹成 0/丢维度。
    """
    if isinstance(covariates, (str, bytes)) or not isinstance(covariates, Sequence):
        raise CovariateInputError(
            "协变量必须是长度为 "
            f"{len(COVARIATES)} 的数值序列，实际 {type(covariates).__name__}"
        )
    values = tuple(covariates)
    if len(values) != len(COVARIATES):
        raise CovariateInputError(
            f"协变量需要 {len(COVARIATES)} 维 {COVARIATES}，实际 {len(values)} 维"
        )
    out: list[float] = []
    for i, value in enumerate(values):
        name = COVARIATES[i]
        if isinstance(value, bool) or value is None or not isinstance(value, (int, float)):
            raise CovariateInputError(f"协变量 {name} 非数值或缺失: {value!r}")
        x = float(value)
        if not math.isfinite(x):
            raise CovariateInputError(f"协变量 {name} 非有限: {x!r}")
        out.append(x)
    return tuple(out)


def validate_covariates(
    covariates: Sequence[float],
) -> tuple[tuple[float, ...], tuple[str, ...]]:
    """严格校验 + 越界钳制；返回 ``(域内协变量, 被钳制列名)``。"""
    values = _checked_covariates(covariates)
    out: list[float] = []
    clamped: list[str] = []
    for i, (value, (lo, hi)) in enumerate(zip(values, COVARIATE_BOUNDS)):
        bounded = min(max(value, lo), hi)
        if bounded != value:
            clamped.append(COVARIATES[i])
        out.append(bounded)
    return tuple(out), tuple(clamped)


# ── 参数 ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class HazardParams:
    """分段指数危害参数。

    ``log_h0``/``betas`` 都在**标准化后的协变量空间**里；``scaler_mean`` /
    ``scaler_scale`` 由训练集确定，预测时用同一套变换。
    """

    log_h0: tuple[float, ...]
    betas: tuple[float, ...] = (0.0, 0.0, 0.0, 0.0)
    scaler_mean: tuple[float, ...] = (0.0, 0.0, 0.0, 0.0)
    scaler_scale: tuple[float, ...] = (1.0, 1.0, 1.0, 1.0)

    def __post_init__(self) -> None:
        if len(self.log_h0) != N_SEGMENTS:
            raise ValueError(f"log_h0 需要 {N_SEGMENTS} 段，实际 {len(self.log_h0)}")
        if len(self.betas) != len(COVARIATES):
            raise ValueError(f"betas 需要 {len(COVARIATES)} 个，实际 {len(self.betas)}")

    @property
    def h0(self) -> tuple[float, ...]:
        return tuple(math.exp(x) for x in self.log_h0)

    def scaled(self, covariates: Sequence[float]) -> tuple[float, ...]:
        values = _checked_covariates(covariates)
        return tuple(
            (x - m) / (s if s > 0 else 1.0)
            for x, m, s in zip(values, self.scaler_mean, self.scaler_scale)
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "log_h0": list(self.log_h0),
            "betas": list(self.betas),
            "scaler_mean": list(self.scaler_mean),
            "scaler_scale": list(self.scaler_scale),
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> HazardParams:
        return cls(
            log_h0=tuple(float(x) for x in d["log_h0"]),
            betas=tuple(float(x) for x in d.get("betas", ())),
            scaler_mean=tuple(float(x) for x in d.get("scaler_mean", (0.0,) * 4)),
            scaler_scale=tuple(float(x) for x in d.get("scaler_scale", (1.0,) * 4)),
        )


def _eta(params: HazardParams, covariates: Sequence[float], u_a: float = 0.0) -> float:
    xs = params.scaled(covariates)
    return sum(b * x for b, x in zip(params.betas, xs)) + float(u_a)


def _base_integral(params: HazardParams, age_s: float) -> float:
    """``∫0^age h0[seg(s)] ds``（未乘 ``exp(η)``）。"""
    age = max(0.0, float(age_s))
    total = 0.0
    for i in range(N_SEGMENTS):
        lo, hi = segment_bounds(i)
        if age <= lo:
            break
        span = min(age, hi) - lo
        if span > 0:
            total += math.exp(params.log_h0[i]) * span
        if age <= hi:
            break
    return total


def cumulative_hazard(
    params: HazardParams,
    covariates: Sequence[float],
    age_s: float,
    u_a: float = 0.0,
) -> float:
    """H(age) = ∫0^age h(s) ds。"""
    return math.exp(_eta(params, covariates, u_a)) * _base_integral(params, age_s)


def survival(
    params: HazardParams,
    covariates: Sequence[float],
    age_s: float,
    horizon_s: float,
    u_a: float = 0.0,
) -> float:
    """从年龄 ``age_s`` 再存活 ``horizon_s`` 的条件概率。"""
    if horizon_s <= 0:
        return 1.0
    h0 = cumulative_hazard(params, covariates, age_s, u_a)
    h1 = cumulative_hazard(params, covariates, age_s + horizon_s, u_a)
    return math.exp(-max(0.0, h1 - h0))


def hazard_at(
    params: HazardParams,
    covariates: Sequence[float],
    age_s: float,
    u_a: float = 0.0,
) -> float:
    """瞬时危害 h(age)（每秒）。"""
    return math.exp(params.log_h0[segment_index(age_s)] + _eta(params, covariates, u_a))


def expected_residual_life(
    params: HazardParams,
    covariates: Sequence[float],
    age_s: float = 0.0,
    u_a: float = 0.0,
    *,
    cap_s: float = 1e9,
) -> float:
    """E[RUL] = ∫age^∞ S(t|age) dt；分段解析求和，末段用指数尾。"""
    age = max(0.0, float(age_s))
    eta = _eta(params, covariates, u_a)
    rel = 1.0  # 从 age 起的相对存活
    total = 0.0
    for i in range(N_SEGMENTS):
        lo, hi = segment_bounds(i)
        if age >= hi:
            continue
        start = max(age, lo)
        rate = math.exp(params.log_h0[i] + eta)
        if hi == math.inf:
            total += rel / rate if rate > 0 else cap_s
            break
        span = hi - start
        if span <= 0:
            continue
        if rate * span < 1e-9:
            piece = rel * span
            rel *= math.exp(-rate * span)
        else:
            decay = math.exp(-rate * span)
            piece = rel * (1.0 - decay) / rate
            rel *= decay
        total += piece
        if total >= cap_s:
            return cap_s
    return min(total, cap_s)


@dataclass(frozen=True)
class Prediction:
    age_s: float
    p_survive: dict[int, float]
    eul_s: float
    hazard_now: float
    frailty: float = 0.0
    #: 公开预测入口对越过经验域的列所做的钳制登记。
    clamped: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        # 只输出实际请求的时间窗；缺失窗口不能伪装成 p=0（必死）。
        out: dict[str, Any] = {"age_s": round(self.age_s, 1)}
        horizon_keys = {
            300: "p_survive_5m",
            900: "p_survive_15m",
            3600: "p_survive_60m",
        }
        for horizon, key in horizon_keys.items():
            if horizon in self.p_survive:
                out[key] = round(self.p_survive[horizon], 6)
        out.update(
            {
                "eul_s": round(self.eul_s, 1),
                "hazard_now": self.hazard_now,
                "frailty": round(self.frailty, 6),
            }
        )
        if self.clamped:
            out["covariates_clamped"] = list(self.clamped)
        return out


def predict(
    params: HazardParams,
    covariates: Sequence[float],
    *,
    age_s: float = 0.0,
    u_a: float = 0.0,
    horizons: Iterable[int] = (300, 900, 3600),
) -> Prediction:
    values, clamped = validate_covariates(covariates)
    requested = tuple(int(h) for h in horizons)
    return Prediction(
        age_s=float(age_s),
        p_survive={
            horizon: survival(params, values, age_s, horizon, u_a)
            for horizon in requested
        },
        eul_s=expected_residual_life(params, values, age_s, u_a),
        hazard_now=hazard_at(params, values, age_s, u_a),
        frailty=float(u_a),
        clamped=clamped,
    )

# ── MLE ─────────────────────────────────────────────────────────────────────


@dataclass
class FitResult:
    params: HazardParams
    loglik: float
    iterations: int
    converged: bool
    events: int
    censored: int
    events_by_segment: tuple[int, ...]
    exposure_by_segment: tuple[float, ...]
    note: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "loglik": round(self.loglik, 4),
            "iterations": self.iterations,
            "converged": self.converged,
            "events": self.events,
            "censored": self.censored,
            "events_by_segment": list(self.events_by_segment),
            "exposure_by_segment_s": [round(x, 1) for x in self.exposure_by_segment],
            "h0_per_hour": [round(x * 3600.0, 6) for x in self.params.h0],
            "betas": [round(x, 6) for x in self.params.betas],
            "note": self.note,
        }

    def to_dict(self) -> dict[str, Any]:
        """无损持久化拟合结果（``as_dict`` 仍保留报告用的舍入格式）。"""
        return {
            "params": self.params.to_dict(),
            "loglik": self.loglik,
            "iterations": self.iterations,
            "converged": self.converged,
            "events": self.events,
            "censored": self.censored,
            "events_by_segment": list(self.events_by_segment),
            "exposure_by_segment": list(self.exposure_by_segment),
            "note": self.note,
        }

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        fallback_params: HazardParams | None = None,
    ) -> FitResult:
        params_data = data.get("params")
        params = (
            HazardParams.from_dict(params_data)
            if isinstance(params_data, dict)
            else fallback_params
        )
        if params is None:
            raise ValueError("拟合结果缺少 params")
        exposure = data.get("exposure_by_segment", data.get("exposure_by_segment_s", ()))
        events_by_segment = data.get("events_by_segment", ())
        if len(events_by_segment) != N_SEGMENTS or len(exposure) != N_SEGMENTS:
            raise ValueError("拟合结果的分段统计维度不符")
        return cls(
            params=params,
            loglik=float(data.get("loglik", 0.0)),
            iterations=int(data.get("iterations", 0)),
            converged=bool(data.get("converged", False)),
            events=int(data.get("events", 0)),
            censored=int(data.get("censored", 0)),
            events_by_segment=tuple(int(x) for x in events_by_segment),
            exposure_by_segment=tuple(float(x) for x in exposure),
            note=str(data.get("note", "")),
        )


def _clean_observations(rows: Iterable[LeaseObservation]) -> list[LeaseObservation]:
    out: list[LeaseObservation] = []
    for row in rows:
        if not _finite(row.duration_s) or float(row.duration_s) <= 0.0:
            continue
        if not row.account:
            continue
        out.append(row)
    return out


def _scaler(rows: Sequence[LeaseObservation]) -> tuple[tuple[float, ...], tuple[float, ...]]:
    """按每列的已知值计算标准化参数，缺失值不以 0 参与均值。"""
    means: list[float] = []
    scales: list[float] = []
    for j, name in enumerate(COVARIATES):
        values = [
            float(row.covariates[j])
            for row in rows
            if name not in row.missing_covariates
        ]
        # 一列全缺失时没有可估计的列均值；0 是唯一稳定的中性缺省，且
        # missing_covariates 仍保留在观测上供审计。
        n = len(values)
        mean = sum(values) / n if n else 0.0
        var = sum((x - mean) ** 2 for x in values) / n if n else 0.0
        means.append(mean)
        scales.append(math.sqrt(var) if var > 1e-12 else 1.0)
    return tuple(means), tuple(scales)


def _segment_exposure(duration_s: float) -> tuple[float, ...]:
    """各分段的随访暴露（秒）。"""
    age = max(0.0, float(duration_s))
    out = []
    for i in range(N_SEGMENTS):
        lo, hi = segment_bounds(i)
        out.append(max(0.0, min(age, hi) - lo))
    return tuple(out)


def _objective(
    theta: Sequence[float],
    rows: Sequence[LeaseObservation],
    scaler_mean: Sequence[float],
    scaler_scale: Sequence[float],
    l2_beta: float,
) -> tuple[float, list[float]]:
    """返回 (loglik, gradient)。θ = [log_h0 × 5, β × 4]。"""
    log_h0 = list(theta[:N_SEGMENTS])
    betas = list(theta[N_SEGMENTS:])
    events_by_seg = [0] * N_SEGMENTS
    exposure = [0.0] * N_SEGMENTS
    grad_h0 = [0.0] * N_SEGMENTS
    grad_beta = [0.0] * len(COVARIATES)
    loglik = 0.0
    for row in rows:
        covariates = row.covariates_with(scaler_mean)
        xs = [
            (covariates[j] - scaler_mean[j])
            / (scaler_scale[j] if scaler_scale[j] > 0 else 1.0)
            for j in range(len(COVARIATES))
        ]
        eta = sum(b * x for b, x in zip(betas, xs))
        exp_eta = math.exp(eta)
        seg = segment_index(row.duration_s)
        if row.event:
            events_by_seg[seg] += 1
            loglik += log_h0[seg] + eta
        base = 0.0
        spans = _segment_exposure(row.duration_s)
        for i in range(N_SEGMENTS):
            span = spans[i]
            if span <= 0:
                continue
            exposure[i] += span * exp_eta
            base += math.exp(log_h0[i]) * span
            # dL/dlogh0_i = events_i - Σ_j h0_i * exp(η_j) * span_ij
            grad_h0[i] -= math.exp(log_h0[i]) * span * exp_eta
        cum = exp_eta * base
        loglik -= cum
        # dL/dβ_j = Σ x_ij (d_i - H_i)
        if row.event:
            grad_h0[seg] += 1.0
        delta = (1.0 if row.event else 0.0) - cum
        for j in range(len(COVARIATES)):
            grad_beta[j] += xs[j] * delta
    # 轻微 L2：β 收缩，h0 不收缩（h0 已有分段内的事件/暴露支持）。
    if l2_beta > 0:
        for j, b in enumerate(betas):
            loglik -= 0.5 * l2_beta * b * b
            grad_beta[j] -= l2_beta * b
    return loglik, grad_h0 + grad_beta


def fit_pooled(
    rows: Iterable[LeaseObservation],
    *,
    max_iter: int = 300,
    tol: float = 1e-8,
    l2_beta: float = 1e-4,
    scaler: tuple[Sequence[float], Sequence[float]] | None = None,
) -> FitResult:
    """分段指数 MLE（含 4 个协变量），带回溯线搜索的梯度上升。"""
    data = _clean_observations(rows)
    if not data:
        raise ValueError("没有可用的租约观测")
    means, scales = scaler if scaler is not None else _scaler(data)

    events_by_seg = [0] * N_SEGMENTS
    raw_exposure = [0.0] * N_SEGMENTS
    for row in data:
        seg = segment_index(row.duration_s)
        if row.event:
            events_by_seg[seg] += 1
        for i, span in enumerate(_segment_exposure(row.duration_s)):
            raw_exposure[i] += span
    total_events = sum(events_by_seg)
    total_exposure = sum(raw_exposure)
    global_rate = (total_events + 0.5) / max(total_exposure, 1.0)
    theta = [
        math.log(max((events_by_seg[i] + 0.5) / max(raw_exposure[i], 1.0), global_rate * 1e-3))
        for i in range(N_SEGMENTS)
    ] + [0.0] * len(COVARIATES)

    loglik, grad = _objective(theta, data, means, scales, l2_beta)
    step = 0.5
    converged = False
    iterations = 0
    for iterations in range(1, max_iter + 1):
        # 梯度按最大分量归一，避免不同量纲把步长锁死。
        gmax = max((abs(g) for g in grad), default=0.0)
        if gmax <= 1e-10:
            converged = True
            break
        direction = [g / gmax for g in grad]
        accepted = False
        for _ in range(60):
            cand = [t + step * d for t, d in zip(theta, direction)]
            cand_ll, cand_grad = _objective(cand, data, means, scales, l2_beta)
            if cand_ll >= loglik - 1e-12:
                improvement = cand_ll - loglik
                theta, loglik, grad = cand, cand_ll, cand_grad
                step = min(step * 1.3, 10.0)
                accepted = True
                if improvement < tol * (1.0 + abs(loglik)):
                    converged = True
                break
            step *= 0.5
        if converged:
            break
        if not accepted or step < 1e-12:
            break

    params = HazardParams(
        log_h0=tuple(theta[:N_SEGMENTS]),
        betas=tuple(theta[N_SEGMENTS:]),
        scaler_mean=tuple(float(x) for x in means),
        scaler_scale=tuple(float(x) for x in scales),
    )
    return FitResult(
        params=params,
        loglik=loglik,
        iterations=iterations,
        converged=converged,
        events=total_events,
        censored=len(data) - total_events,
        events_by_segment=tuple(events_by_seg),
        exposure_by_segment=tuple(raw_exposure),
    )


def shrink_account_frailty(
    rows: Iterable[LeaseObservation],
    params: HazardParams,
    *,
    strength: float = 5.0,
    clip: float = 1.5,
) -> dict[str, float]:
    """账号脆弱性 u_a 的 Gamma-Poisson 收缩。

    先验 λ_a=exp(u_a) ~ Gamma(k, k)（均值 1，强度 k 个“伪事件”）；给定 λ_a
    时事件数 ~ Poisson(λ_a·E_a)。后验均值::

        λ_a = (O_a + k) / (E_a + k)

    观测少的账号被拉回 1（无信息），观测多的账号保留自己的风险。O_a 是
    事件数，E_a 是汇总模型下该账号的期望事件数（累积危害）。
    """
    k = max(1e-6, float(strength))
    per: dict[str, list[float]] = {}
    for row in _clean_observations(rows):
        slot = per.setdefault(row.account, [0.0, 0.0])
        if row.event:
            slot[0] += 1.0
        covariates = row.covariates_with(params.scaler_mean)
        slot[1] += cumulative_hazard(params, covariates, row.duration_s, 0.0)
    out: dict[str, float] = {}
    for account, (observed, expected) in per.items():
        lam = (observed + k) / (max(0.0, expected) + k)
        out[account] = max(-clip, min(clip, math.log(max(lam, 1e-9))))
    return out


@dataclass(frozen=True)
class HazardModel:
    """双窗拟合结果：主窗参数 + 先验窗参数 + 收缩后的账号脆弱性。"""

    params: HazardParams
    main_fit: FitResult
    prior_fit: FitResult | None
    blend_weight: float
    frailty: dict[str, float] = field(default_factory=dict)
    frailty_strength: float = 5.0

    def u_for(self, account: str) -> float:
        return float(self.frailty.get(account, 0.0))

    def predict(
        self,
        covariates: Sequence[float],
        *,
        account: str = "",
        age_s: float = 0.0,
        horizons: Iterable[int] = (300, 900, 3600),
    ) -> Prediction:
        return predict(
            self.params,
            covariates,
            age_s=age_s,
            u_a=self.u_for(account),
            horizons=horizons,
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "params": self.params.to_dict(),
            "main_fit": self.main_fit.as_dict(),
            "prior_fit": self.prior_fit.as_dict() if self.prior_fit else None,
            "blend_weight": round(self.blend_weight, 6),
            "frailty_strength": self.frailty_strength,
            "frailty": {k: round(v, 6) for k, v in sorted(self.frailty.items())},
        }

    def to_dict(self) -> dict[str, Any]:
        """无损持久化模型；报告字段请使用 ``as_dict``。"""
        return {
            "params": self.params.to_dict(),
            "main_fit": self.main_fit.to_dict(),
            "prior_fit": self.prior_fit.to_dict() if self.prior_fit else None,
            "blend_weight": self.blend_weight,
            "frailty_strength": self.frailty_strength,
            "frailty": dict(self.frailty),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> HazardModel:
        params = HazardParams.from_dict(data["params"])
        main_data = data.get("main_fit")
        if not isinstance(main_data, dict):
            raise ValueError("模型缺少 main_fit")
        main_fit = FitResult.from_dict(main_data, fallback_params=params)
        prior_data = data.get("prior_fit")
        prior_fit = (
            FitResult.from_dict(prior_data, fallback_params=params)
            if isinstance(prior_data, dict)
            else None
        )
        raw_frailty = data.get("frailty", {})
        if not isinstance(raw_frailty, dict):
            raise ValueError("模型 frailty 必须是对象")
        return cls(
            params=params,
            main_fit=main_fit,
            prior_fit=prior_fit,
            blend_weight=float(data.get("blend_weight", 1.0)),
            frailty={str(k): float(v) for k, v in raw_frailty.items()},
            frailty_strength=float(data.get("frailty_strength", 5.0)),
        )


def fit_model(
    main_rows: Iterable[LeaseObservation],
    prior_rows: Iterable[LeaseObservation] = (),
    *,
    prior_strength_events: float = 200.0,
    frailty_strength: float = 5.0,
    l2_beta: float = 1e-4,
) -> HazardModel:
    """24h 主窗 MLE → 向 7d 先验窗按事件数收缩 → 账号脆弱性收缩。

    收缩权重 ``w = O_main / (O_main + prior_strength_events)``：主窗事件
    越少，越依赖 7d 先验；参数在 log 空间线性混合（h0 与 β 用同一 w）。
    先验窗为空时退化为纯主窗拟合。
    """
    main = list(main_rows)
    prior = list(prior_rows)
    if not main:
        if not prior:
            raise ValueError("主窗与先验窗都没有可用观测")
        # 24h 主窗为空（冷启动/刚部署）：退化为只用先验窗，权重记 0。
        prior_only = fit_pooled(prior, l2_beta=l2_beta)
        return HazardModel(
            params=prior_only.params,
            main_fit=prior_only,
            prior_fit=prior_only,
            blend_weight=0.0,
            frailty=shrink_account_frailty(
                prior, prior_only.params, strength=frailty_strength
            ),
            frailty_strength=float(frailty_strength),
        )
    main_fit = fit_pooled(main, l2_beta=l2_beta)
    # 先验窗必须复用主窗 scaler，否则 β 不在同一量纲上，混合没有意义。
    main_scaler = (main_fit.params.scaler_mean, main_fit.params.scaler_scale)
    prior_fit = (
        fit_pooled(prior, l2_beta=l2_beta, scaler=main_scaler) if prior else None
    )
    w = 1.0
    params = main_fit.params
    if prior_fit is not None:
        w = main_fit.events / (main_fit.events + max(0.0, float(prior_strength_events)))
        p = prior_fit.params
        blended_log_h0 = tuple(
            w * a + (1.0 - w) * b for a, b in zip(main_fit.params.log_h0, p.log_h0)
        )
        blended_betas = tuple(
            w * a + (1.0 - w) * b for a, b in zip(main_fit.params.betas, p.betas)
        )
        params = HazardParams(
            log_h0=blended_log_h0,
            betas=blended_betas,
            scaler_mean=main_fit.params.scaler_mean,
            scaler_scale=main_fit.params.scaler_scale,
        )
    frailty = shrink_account_frailty(main, params, strength=frailty_strength)
    return HazardModel(
        params=params,
        main_fit=main_fit,
        prior_fit=prior_fit,
        blend_weight=w,
        frailty=frailty,
        frailty_strength=float(frailty_strength),
    )


# ── 校准检验 ────────────────────────────────────────────────────────────────


@dataclass
class CalibrationResult:
    horizon_s: int
    landmark_s: float
    n: int
    n_events: int
    base_rate: float
    brier: float
    brier_base: float
    brier_skill: float
    log_loss: float
    ece: float
    reliability: list[dict[str, Any]] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "horizon_s": self.horizon_s,
            "landmark_s": self.landmark_s,
            "n": self.n,
            "n_events": self.n_events,
            "base_rate": round(self.base_rate, 6),
            "brier": round(self.brier, 6),
            "brier_base": round(self.brier_base, 6),
            "brier_skill": round(self.brier_skill, 6),
            "log_loss": round(self.log_loss, 6),
            "ece": round(self.ece, 6),
            "reliability": self.reliability,
        }

    def table_row(self) -> str:
        return (
            f"| {self.horizon_s // 60}m | {self.n} | {self.n_events} | "
            f"{self.base_rate:.3f} | {self.brier:.4f} | {self.brier_base:.4f} | "
            f"{self.brier_skill:+.4f} | {self.ece:.4f} |"
        )


def _calibration_pairs(
    rows: Sequence[LeaseObservation],
    model: HazardModel,
    horizon_s: int,
    landmark_s: float,
) -> list[tuple[float, int]]:
    pairs: list[tuple[float, int]] = []
    end = float(landmark_s) + float(horizon_s)
    for row in rows:
        if row.duration_s < landmark_s:
            continue
        if row.event and row.duration_s <= landmark_s:
            continue
        if not row.event and row.duration_s < end:
            # 删失在预测时点之前：结果未知，按完整病例分析排除。
            continue
        # y=1 表示“活过 horizon”（与 p_survive 同向）；死亡才是 0。
        y = 0 if (row.event and row.duration_s <= end) else 1
        covariates, _ = validate_covariates(
            row.covariates_with(model.params.scaler_mean)
        )
        p = survival(
            model.params,
            covariates,
            landmark_s,
            horizon_s,
            model.u_for(row.account),
        )
        pairs.append((p, y))
    return pairs


def calibrate(
    rows: Iterable[LeaseObservation],
    model: HazardModel,
    *,
    horizons: Iterable[int] = (300, 900, 3600),
    landmark_s: float = 0.0,
    n_bins: int = 10,
) -> list[CalibrationResult]:
    """留出集校准：Brier / Brier skill / log-loss / ECE + 可靠性分箱。

    对每个时间窗只保留“在 landmark 仍存活”且结果可判定的观测；删失发生在
    landmark+horizon 之前的样本被排除（完整病例分析）。报告里必须写清这个
    口径，避免把删失当存活。
    """
    data = _clean_observations(rows)
    out: list[CalibrationResult] = []
    for horizon in horizons:
        pairs = _calibration_pairs(data, model, int(horizon), float(landmark_s))
        if not pairs:
            out.append(
                CalibrationResult(
                    horizon_s=int(horizon),
                    landmark_s=float(landmark_s),
                    n=0,
                    n_events=0,
                    base_rate=0.0,
                    brier=0.0,
                    brier_base=0.0,
                    brier_skill=0.0,
                    log_loss=0.0,
                    ece=0.0,
                )
            )
            continue
        n = len(pairs)
        survived = sum(y for _, y in pairs)
        events = n - survived
        base = survived / n  # 基准存活率（Brier 基准用）
        brier = sum((p - y) ** 2 for p, y in pairs) / n
        brier_base = sum((base - y) ** 2 for _, y in pairs) / n
        eps = 1e-9
        log_loss = -sum(
            y * math.log(max(eps, min(1 - eps, p)))
            + (1 - y) * math.log(max(eps, min(1 - eps, 1 - p)))
            for p, y in pairs
        ) / n
        # 可靠性分箱（等宽），ECE = Σ n_b/n · |obs_b - pred_b|。
        bins: list[list[tuple[float, int]]] = [[] for _ in range(n_bins)]
        for p, y in pairs:
            idx = min(n_bins - 1, max(0, int(p * n_bins)))
            bins[idx].append((p, y))
        reliability: list[dict[str, Any]] = []
        ece = 0.0
        for idx, bucket in enumerate(bins):
            if not bucket:
                continue
            pred = sum(p for p, _ in bucket) / len(bucket)
            obs = sum(y for _, y in bucket) / len(bucket)
            weight = len(bucket) / n
            ece += weight * abs(obs - pred)
            reliability.append(
                {
                    "bin": f"{idx / n_bins:.1f}-{(idx + 1) / n_bins:.1f}",
                    "n": len(bucket),
                    "pred": round(pred, 4),
                    "obs": round(obs, 4),
                }
            )
        out.append(
            CalibrationResult(
                horizon_s=int(horizon),
                landmark_s=float(landmark_s),
                n=n,
                n_events=events,
                base_rate=base,
                brier=brier,
                brier_base=brier_base,
                brier_skill=(1.0 - brier / brier_base) if brier_base > 0 else 0.0,
                log_loss=log_loss,
                ece=ece,
                reliability=reliability,
            )
        )
    return out


# ── JSONL 适配 ──────────────────────────────────────────────────────────────


def load_observations(path: str | Path) -> list[LeaseObservation]:
    """从 canonical 轨迹 JSONL 读观测（``status`` 决定事件/删失）。"""
    target = Path(path)
    out: list[LeaseObservation] = []
    for raw in target.read_text(encoding="utf-8", errors="replace").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            row = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if not isinstance(row, dict):
            continue
        obs = observation_from_row(row)
        if obs is not None:
            out.append(obs)
    return out


def observations_from_executor_events(
    rows: Iterable[dict[str, Any]],
    *,
    default_started_at: float = 0.0,
) -> list[LeaseObservation]:
    """relay 的 ``executor-events.jsonl`` → lost 事件观测（无删失）。

    这些行只有 ``uptime_s`` 与死亡原因，没有协变量；协变量默认 0，调用方
    可以再按账号/时间补齐。``reason`` 里的计划内断开（normal/stop/rotation）
    不是事件，直接跳过（与控制器 ``_death_event_is_abnormal`` 同口径）。
    """
    out: list[LeaseObservation] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        reason = str(row.get("reason") or "")
        if _planned_disconnect(reason) or _init_failure_reason(reason):
            continue
        uptime = row.get("uptime_s")
        if not _finite(uptime) or float(uptime) <= 0:
            continue
        account = str(row.get("account") or row.get("name") or "")
        if not account:
            continue
        dead_at = row.get("dead_at_unix")
        started = (
            float(dead_at) - float(uptime)
            if _finite(dead_at)
            else float(default_started_at)
        )
        out.append(
            LeaseObservation(
                account=account,
                duration_s=float(uptime),
                event=True,
                started_at=started,
                backend=str(row.get("name") or ""),
                missing_covariates=COVARIATES,
            )
        )
    return out


def observations_from_rotation_actions(
    rows: Iterable[dict[str, Any]],
) -> list[LeaseObservation]:
    """``rotation.jsonl`` 的 ``rotation_action`` → 租约区间观测。

    * ``CreateLease``/``Bootstrap`` 开始一个区间；
    * ``StopLease``/``UnassignLease`` 结束为 **stopped（删失）**；
    * 没有结束行且已超出最后时间戳的区间也按删失处理。

    rotation 日志没有 ``lost`` 字段（死亡由 executor-events 记录），所以这里
    永远不会产出事件——这正是“lost=事件、stopped=删失”的分离：两者要合并
    使用时，以 executor-events 的死亡事件覆盖同账号/同区间的删失。
    """
    starts: dict[str, dict[str, Any]] = {}
    ends: dict[str, float] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        event = str(row.get("event") or "")
        if event != "rotation_action":
            continue
        action = str(row.get("action") or "")
        lease_id = str(row.get("lease_id") or "")
        at = row.get("at")
        if not lease_id or not _finite(at):
            continue
        if action in ("CreateLease", "Bootstrap"):
            starts.setdefault(lease_id, row)
        elif action in ("StopLease", "UnassignLease"):
            ends.setdefault(lease_id, float(at))
    out: list[LeaseObservation] = []
    for lease_id, row in starts.items():
        start = float(row.get("at"))
        end = ends.get(lease_id)
        if end is None:
            continue
        duration = end - start
        if duration <= 0:
            continue
        account = str(row.get("account") or row.get("backend") or "")
        if not account:
            continue
        out.append(
            LeaseObservation(
                account=account,
                duration_s=duration,
                event=False,
                started_at=start,
                backend=str(row.get("backend") or ""),
                missing_covariates=COVARIATES,
            )
        )
    return out


def split_windows(
    rows: Sequence[LeaseObservation],
    now: float,
    *,
    main_s: float = 24 * 3600.0,
    prior_s: float = 7 * 24 * 3600.0,
) -> tuple[list[LeaseObservation], list[LeaseObservation]]:
    """按 ``started_at`` 切 24h 主窗与 (now-7d, now-24h] 先验窗。"""
    main: list[LeaseObservation] = []
    prior: list[LeaseObservation] = []
    main_start = float(now) - float(main_s)
    prior_start = float(now) - float(prior_s)
    for row in rows:
        at = float(row.started_at)
        if at > float(now) + 60.0:
            continue
        if at >= main_start:
            main.append(row)
        elif at >= prior_start:
            prior.append(row)
    return main, prior


def _init_failure_reason(reason: str) -> bool:
    text = reason.lower()
    return any(
        token in text
        for token in ("init", "bringup", "bring-up", "bootstrap", "startup")
    )


def _planned_disconnect(reason: str) -> bool:
    text = reason.lower()
    return any(
        token in text
        for token in ("normal", "planned", "rotation", "stop", "shutdown", "signout")
    )
