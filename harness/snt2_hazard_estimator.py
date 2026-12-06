#!/usr/bin/env python3
"""SNT-2 区间删失竞争风险危害估计器（stdlib-only）。

规格（设计文档 §4）::

    死亡租约贡献似然 L = S(L_i) - S(R_i)（按死因 cause-specific 拆分），
    删失租约贡献 S(C_i)；分段指数基线（分钟）:
    0-2 / 2-5 / 5-10 / 10-15 / 15-30 / 30-60 / 60-120 / 120-240 / 240-720。
    竞争风险: platform_cap 与 recycled 等死因分开估 cause-specific hazard;
    账号 gamma frailty（empirical Bayes 向 provider 均值收缩）;
    时变协变量 busy / starts24 / load 以 Cox 乘性调整叠加分段基线。

只产出版本化参数表（与 harness/lease_params.py 的 SEED 同构），不改生产派发参数。
"""
from __future__ import annotations

import argparse
import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence

SEGMENT_EDGES_MIN = (2.0, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 240.0, 720.0)
SEGMENT_LABELS = ("0-2", "2-5", "5-10", "10-15", "15-30", "30-60", "60-120", "120-240", "240-720")
N_SEGMENTS = len(SEGMENT_EDGES_MIN)
SEGMENT_LENGTHS_MIN = tuple(
    (SEGMENT_EDGES_MIN[0],) + tuple(SEGMENT_EDGES_MIN[i] - SEGMENT_EDGES_MIN[i - 1] for i in range(1, N_SEGMENTS))
)
CAUSES = ("platform_cap", "recycled_1006", "quota_reject", "executor_crash", "manual", "unknown")
#: 参与拟合的协变量（标准化后进入 eta）。
COVARIATES = ("busy", "starts24", "load")
ZERO_DEATH_UPPER_BOUND = 3.0  # 零死亡层 95% 上界 ≈ 3 / 暴露分钟（rule of three）
PARAM_FORMAT = "h1-params-v2"


@dataclass(frozen=True)
class LeaseRecord:
    """归一化 SNT-1 租约记录；时间戳 Unix 秒。"""
    lease_id: str
    provider: str
    account: str
    t_allocate: float
    t_register: float | None
    last_alive_probe: float | None
    first_dead_probe: float | None
    death_cause: str
    state_timeline: tuple[dict[str, Any], ...] = ()
    starts_24h_at_alloc: float = 0.0
    quota_tier: str = ""
    successor: dict[str, Any] | None = None
    sessions: tuple[dict[str, Any], ...] = ()
    busy: float = 0.0
    load: float = 0.0


def parse_record(row: dict[str, Any]) -> LeaseRecord:
    """解析一条 SNT-1 JSON 对象。"""
    return LeaseRecord(
        lease_id=str(row.get("lease_id", "")),
        provider=str(row.get("provider", "")),
        account=str(row.get("account", "")),
        t_allocate=float(row["t_allocate"]),
        t_register=None if row.get("t_register") is None else float(row["t_register"]),
        last_alive_probe=None if row.get("last_alive_probe") is None else float(row["last_alive_probe"]),
        first_dead_probe=None if row.get("first_dead_probe") is None else float(row["first_dead_probe"]),
        death_cause=str(row.get("death_cause", "") or ""),
        state_timeline=tuple(row.get("state_timeline") or ()),
        starts_24h_at_alloc=float(row.get("starts_24h_at_alloc", 0.0) or 0.0),
        quota_tier=str(row.get("quota_tier", "")),
        successor=row.get("successor"),
        sessions=tuple(row.get("sessions") or ()),
        busy=float(row.get("busy", 1.0 if row.get("sessions") else 0.0) or 0.0),
        load=float(row.get("load", 0.0) or 0.0),
    )


def load_jsonl(path: str | Path) -> list[LeaseRecord]:
    out: list[LeaseRecord] = []
    with Path(path).open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                out.append(parse_record(json.loads(line)))
    return out


@dataclass(frozen=True)
class Obs:
    """一条租约的删失观测（分钟制）。event=True 为死于 cause 的区间删失 (L,R]；否则在 C 处删失。"""
    provider: str
    account: str
    event: bool
    cause: str
    L: float
    R: float
    x: tuple[float, float, float]  # busy, starts24, load


def _segment_bounds(i: int) -> tuple[float, float]:
    lo = 0.0 if i == 0 else SEGMENT_EDGES_MIN[i - 1]
    return lo, SEGMENT_EDGES_MIN[i]


def _cum_span(seg: int, t: float) -> float:
    """[0, t] 与第 seg 段的重叠长度（最后一段无上界）。"""
    if t <= 0.0:
        return 0.0
    lo, hi = _segment_bounds(seg)
    if t <= lo:
        return 0.0
    if seg == N_SEGMENTS - 1 or t < hi:
        return t - lo
    return hi - lo


def _seg_span(seg: int, t: float) -> float:
    """第 seg 段与 [0, t] 的重叠长度。"""
    lo, hi = _segment_bounds(seg)
    if t <= lo:
        return 0.0
    upper = t if (seg == N_SEGMENTS - 1 or t < hi) else hi
    return upper - lo


def to_observations(records: Iterable[LeaseRecord]) -> list[Obs]:
    """SNT-1 记录 → 区间删失观测；时间窗 [t_allocate, probe]，分钟制。"""
    out: list[Obs] = []
    for r in records:
        base = r.t_allocate
        if r.first_dead_probe is not None and r.death_cause:
            L = max(0.0, (r.last_alive_probe or r.first_dead_probe) - base) / 60.0
            R = max(L + 1e-9, (r.first_dead_probe - base) / 60.0)
            out.append(Obs(r.provider, r.account, True, r.death_cause, L, R, (r.busy, r.starts_24h_at_alloc, r.load)))
        elif r.last_alive_probe is not None:
            C = max(0.0, (r.last_alive_probe - base) / 60.0)
            out.append(Obs(r.provider, r.account, False, "", C, C, (r.busy, r.starts_24h_at_alloc, r.load)))
    return out


def _scaler(obs: Sequence[Obs]) -> tuple[tuple[float, ...], tuple[float, ...]]:
    """只做尺度变换（不中心化），保证 eta = Σ β_raw·x_raw，危害量纲与真值可比。"""
    n = max(len(obs), 1)
    means = (0.0, 0.0, 0.0)
    scales = []
    for j in range(3):
        var = sum(o.x[j] ** 2 for o in obs) / n
        scales.append(math.sqrt(var) if var > 1e-12 else 1.0)
    return means, tuple(scales)


def _loglik_grad(
    log_h: list[list[float]],  # [seg][cause_idx] -> log hazard（每分钟）
    betas: Sequence[float],
    obs: Sequence[Obs],
    cause_idx: dict[str, int],
    active_causes: tuple[str, ...],
    means: Sequence[float],
    scales: Sequence[float],
    frailty: dict[str, float],
    l2_beta: float = 1e-4,
) -> tuple[float, list[list[float]], list[float]]:
    """区间删失竞争风险对数似然及对 log_h / β 的解析梯度。

    死亡租约（死因 c0，区间 (L,R]）: P = Σ_s (h_{s,c0}/H_s)·(S(a_s)-S(b_s));
    删失租约: S(C)。S(t)=exp(-λ·B(t))，λ = u_account·exp(β·x_std)，
    B(t) = Σ_s H_s·seg_span(s, t)。
    """
    n_active = len(active_causes)
    H = [sum(math.exp(log_h[s][c]) for c in range(n_active)) for s in range(N_SEGMENTS)]
    grad_h = [[0.0] * n_active for _ in range(N_SEGMENTS)]
    grad_b = [0.0] * 3
    loglik = 0.0
    for o in obs:
        xs = [o.x[j] / scales[j] for j in range(3)]  # means 恒为 0，只缩放
        eta = sum(b * x for b, x in zip(betas, xs))
        lam = frailty.get(o.account, 1.0) * math.exp(eta)
        if not o.event:
            B = sum(H[s] * _seg_span(s, o.R) for s in range(N_SEGMENTS))
            loglik -= lam * B
            for s in range(N_SEGMENTS):
                sp = _seg_span(s, o.R)
                if sp <= 0.0:
                    continue
                for c in range(n_active):
                    grad_h[s][c] -= lam * math.exp(log_h[s][c]) * sp
            for j in range(3):
                grad_b[j] -= xs[j] * lam * B
            continue
        c0 = cause_idx[o.cause]
        # 每段与 (L,R] 的交叠
        segs: list[tuple[int, float, float]] = []
        for s in range(N_SEGMENTS):
            lo, hi = _segment_bounds(s)
            a = max(o.L, lo)
            b = min(o.R, hi) if s < N_SEGMENTS - 1 else o.R
            if a < b:
                segs.append((s, a, b))
        P = 0.0
        B_cache: dict[float, float] = {}

        def B_of(t: float) -> float:
            if t not in B_cache:
                B_cache[t] = sum(H[s] * _seg_span(s, t) for s in range(N_SEGMENTS))
            return B_cache[t]

        D: list[float] = []  # 裸区间概率 S(a)-S(b)
        Q: list[float] = []  # q_{s,c0}
        S_a: list[float] = []
        S_b: list[float] = []
        for s, a, b in segs:
            sa = math.exp(-lam * B_of(a))
            sb = math.exp(-lam * B_of(b))
            S_a.append(sa)
            S_b.append(sb)
            q = math.exp(log_h[s][c0]) / H[s] if H[s] > 0 else 0.0
            Q.append(q)
            D.append(sa - sb)
            P += q * (sa - sb)
        if P <= 0.0:
            P = 1e-300
        loglik += math.log(P)
        inv_P = 1.0 / P
        for k, (s, a, b) in enumerate(segs):
            q0 = math.exp(log_h[s][c0]) / H[s] if H[s] > 0 else 0.0
            Ba, Bb = B_of(a), B_of(b)
            for sc in range(N_SEGMENTS):
                for c in range(n_active):
                    h = math.exp(log_h[sc][c])
                    dD = -lam * h * (S_a[k] * _seg_span(sc, a) - S_b[k] * _seg_span(sc, b))
                    dq = 0.0
                    if sc == s:
                        q_sc = h / H[sc] if H[sc] > 0 else 0.0
                        dq = (q_sc if c == c0 else 0.0) - q_sc * q0
                    grad_h[sc][c] += inv_P * (dq * D[k] + Q[k] * dD)
            for j in range(3):
                grad_b[j] += inv_P * q0 * (-xs[j] * lam) * (S_a[k] * Ba - S_b[k] * Bb)
    if l2_beta > 0:
        for j, b in enumerate(betas):
            loglik -= 0.5 * l2_beta * b * b
            grad_b[j] -= l2_beta * b
    return loglik, grad_h, grad_b


def _flatten(log_h: list[list[float]], betas: Sequence[float]) -> list[float]:
    return [v for row in log_h for v in row] + list(betas)


def _unflatten(theta: Sequence[float], n_active: int) -> tuple[list[list[float]], list[float]]:
    log_h = [list(theta[s * n_active:(s + 1) * n_active]) for s in range(N_SEGMENTS)]
    return log_h, list(theta[N_SEGMENTS * n_active:])


def fit_provider(
    obs: Sequence[Obs],
    *,
    max_iter: int = 3000,
    tol: float = 1e-9,
    frailty: dict[str, float] | None = None,
) -> dict[str, Any]:
    """单个 provider 的分段竞争风险 MLE（回溯线搜索梯度上升）。"""
    obs = [o for o in obs if o.provider == (obs[0].provider if obs else "")]
    if not obs:
        raise ValueError("没有可用的租约观测")
    causes = sorted({o.cause for o in obs if o.event})
    if not causes:
        raise ValueError("该 provider 无死亡事件，无法拟合")
    cause_idx = {c: i for i, c in enumerate(causes)}
    means, scales = _scaler(obs)
    fr = dict(frailty or {})
    # 初值：按段（死亡数/暴露）初始化，死亡段按区间中点归属
    deaths = sum(1 for o in obs if o.event)
    events_seg = [0.0] * N_SEGMENTS
    exposure_seg = [0.0] * N_SEGMENTS
    for o in obs:
        for s in range(N_SEGMENTS):
            exposure_seg[s] += _seg_span(s, o.R)
        if o.event:
            mid = 0.5 * (o.L + o.R)
            for s in range(N_SEGMENTS):
                lo, hi = _segment_bounds(s)
                if lo <= mid < hi or (s == N_SEGMENTS - 1 and mid >= lo):
                    events_seg[s] += 1.0
                    break
    global_rate = (deaths + 0.5) / max(sum(exposure_seg), 1.0)
    log_h0 = [
        [math.log(max((events_seg[s] + 0.5) / max(exposure_seg[s], 1.0), global_rate * 1e-3) / len(causes)) for _ in causes]
        for s in range(N_SEGMENTS)
    ]
    theta = _flatten(log_h0, [0.0, 0.0, 0.0])

    def objective(th: Sequence[float]) -> tuple[float, list[float]]:
        lh, bt = _unflatten(th, len(causes))
        ll, gh, gb = _loglik_grad(lh, bt, obs, cause_idx, tuple(causes), means, scales, fr)
        return ll, _flatten(gh, gb)

    loglik, grad = objective(theta)
    step = 0.5
    converged = False
    iterations = 0
    for iterations in range(1, max_iter + 1):
        gmax = max((abs(g) for g in grad), default=0.0)
        if gmax <= 1e-10:
            converged = True
            break
        direction = [g / gmax for g in grad]
        accepted = False
        for _ in range(60):
            cand = [t + step * d for t, d in zip(theta, direction)]
            cand_ll, cand_grad = objective(cand)
            if cand_ll >= loglik - 1e-12:
                improvement = cand_ll - loglik
                theta, loglik, grad = cand, cand_ll, cand_grad
                step = min(step * 1.3, 10.0)
                accepted = True
                if improvement < tol * (1.0 + abs(loglik)):
                    converged = True
                break
            step *= 0.5
        if converged or not accepted or step < 1e-12:
            break
    lh, bt = _unflatten(theta, len(causes))
    return {
        "causes": causes,
        "cause_idx": cause_idx,
        "log_h": lh,
        "betas_std": bt,
        "means": means,
        "scales": scales,
        "loglik": loglik,
        "iterations": iterations,
        "converged": converged,
        "n": len(obs),
        "deaths": deaths,
    }


def _eb_frailty(
    obs: Sequence[Obs],
    fit: dict[str, Any],
    betas_raw: Sequence[float],
    *,
    theta_var: float = 1.0,
) -> dict[str, float]:
    """经验 Bayes gamma frailty：后验 Gamma(1/θ + d_a, 1/θ + E_a) 的均值。

    小样本账号因先验项 1/θ 被向 provider 均值（frailty=1）收缩。
    """
    H = [sum(math.exp(v) for v in row) for row in fit["log_h"]]
    means, scales = fit["means"], fit["scales"]
    deaths: dict[str, float] = {}
    exposure: dict[str, float] = {}
    for o in obs:
        xs = [o.x[j] / scales[j] for j in range(3)]  # means 恒为 0，只缩放
        eta = sum(b * x for b, x in zip(betas_raw, xs))
        lam = math.exp(eta)
        # 区间删失死亡用区间中点近似暴露时刻，避免上界 R 系统性高估累积危害
        t = 0.5 * (o.L + o.R) if o.event else o.R
        B = sum(H[s] * _seg_span(s, t) for s in range(N_SEGMENTS))
        exposure[o.account] = exposure.get(o.account, 0.0) + lam * B
        if o.event:
            deaths[o.account] = deaths.get(o.account, 0.0) + 1.0
    inv_theta = 1.0 / max(theta_var, 1e-6)
    out = {}
    for a in set(exposure) | set(deaths):
        u = (inv_theta + deaths.get(a, 0.0)) / (inv_theta + exposure.get(a, 0.0))
        out[a] = min(max(u, 0.25), 4.0)  # 夹紧防 EB 正反馈发散
    return out


def estimate_provider(obs: Sequence[Obs], *, eb_rounds: int = 3, theta_var: float = 1.0) -> dict[str, Any]:
    """单 provider 估计：EB frailty 外循环 + 内层回溯梯度上升。"""
    fit = fit_provider(obs, frailty={})
    frailty: dict[str, float] = {}
    for _ in range(max(eb_rounds, 1)):
        frailty = _eb_frailty(obs, fit, fit["betas_std"], theta_var=theta_var)
        fit = fit_provider(obs, frailty=frailty)
    # β 换算到原始量纲
    betas_raw = [fit["betas_std"][j] / fit["scales"][j] for j in range(3)]
    return {**fit, "betas_raw": betas_raw, "frailty": frailty}


@dataclass(frozen=True)
class EstimateResult:
    """版本化输出 + 与上一版本的逐项 diff。"""
    parameters: dict[str, Any]
    diff: list[dict[str, Any]]


def _provider_table(obs: Sequence[Obs], fit: dict[str, Any]) -> dict[str, Any]:
    """provider × segment × cause 危害表 + 样本量 + 误差（与 H1 同构的版本化格式）。"""
    causes = fit["causes"]
    H = [sum(math.exp(v) for v in row) for row in fit["log_h"]]
    deaths_by_cause = {c: 0 for c in CAUSES}
    deaths_seg_cause = [[0 for _ in CAUSES] for _ in range(N_SEGMENTS)]
    exposure_min = [0.0] * N_SEGMENTS
    for o in obs:
        for s in range(N_SEGMENTS):
            exposure_min[s] += _seg_span(s, o.R)
        if o.event and o.cause in deaths_by_cause:
            deaths_by_cause[o.cause] += 1
            mid = 0.5 * (o.L + o.R)
            for s in range(N_SEGMENTS):
                lo, hi = _segment_bounds(s)
                if lo <= mid < hi or (s == N_SEGMENTS - 1 and mid >= lo):
                    deaths_seg_cause[s][CAUSES.index(o.cause)] += 1
                    break
    hazard_by_cause: dict[str, list[float]] = {}
    rel_error: dict[str, list[float | None]] = {}
    upper95: dict[str, list[float | None]] = {}
    for ci, c in enumerate(CAUSES):
        if c in causes:
            fi = fit["cause_idx"][c]
            hazard_by_cause[c] = [math.exp(fit["log_h"][s][fi]) for s in range(N_SEGMENTS)]
        else:
            hazard_by_cause[c] = [0.0] * N_SEGMENTS
        rel_error[c] = [
            round(1.0 / math.sqrt(deaths_seg_cause[s][ci]), 6) if deaths_seg_cause[s][ci] > 0 else None
            for s in range(N_SEGMENTS)
        ]
        upper95[c] = [
            round(ZERO_DEATH_UPPER_BOUND / exposure_min[s], 9) if deaths_seg_cause[s][ci] == 0 and exposure_min[s] > 0 else None
            for s in range(N_SEGMENTS)
        ]
    return {
        "hazard_by_cause": hazard_by_cause,
        "hazard_total": [round(h, 9) for h in H],
        "n_leases": len(obs),
        "deaths_by_cause": deaths_by_cause,
        "deaths_by_segment_cause": [
            {c: deaths_seg_cause[s][ci] for ci, c in enumerate(CAUSES)} for s in range(N_SEGMENTS)
        ],
        "exposure_min_by_segment": [round(e, 3) for e in exposure_min],
        "rel_error_by_cause": rel_error,
        "zero_death_upper95_by_cause": upper95,
        "zero_death_note": "零死亡层 95% 上界 ≈ 3/暴露分钟（rule of three），不确定性高，勿当实测",
        "measured": True,
        "source": "snt2-estimator interval-censored competing-risk MLE + EB frailty",
    }


def build_parameters(records: Sequence[LeaseRecord], *, updated_at: str = "", fit_kw: dict[str, Any] | None = None) -> EstimateResult:
    """全量估计：按 provider 分组拟合，输出 h1-params-v2 参数表 + diff。"""
    obs = to_observations(records)
    if not obs:
        raise ValueError("没有可用的租约观测（空输入或全不可解析）")
    providers: dict[str, list[Obs]] = {}
    for o in obs:
        providers.setdefault(o.provider, []).append(o)
    prov_tables: dict[str, Any] = {}
    betas: dict[str, float] = {}
    frailty: dict[str, dict[str, float]] = {}
    meta: dict[str, Any] = {}
    for prov, rows in sorted(providers.items()):
        fit = estimate_provider(rows, **(fit_kw or {}))
        prov_tables[prov] = _provider_table(rows, fit)
        betas[prov] = dict(zip(COVARIATES, [round(b, 6) for b in fit["betas_raw"]]))
        frailty[prov] = {a: round(u, 6) for a, u in sorted(fit["frailty"].items())}
        meta[prov] = {
            "loglik": round(fit["loglik"], 6),
            "iterations": fit["iterations"],
            "converged": fit["converged"],
            "causes_fitted": fit["causes"],
        }
    params = {
        "format": PARAM_FORMAT,
        "version": 2,
        "updated_at": updated_at or "1970-01-01T00:00:00Z",
        "source": "snt2-estimator",
        "unit": "per_minute",
        "bucket_edges_min": list(SEGMENT_EDGES_MIN),
        "segment_lengths_min": list(SEGMENT_LENGTHS_MIN),
        "providers": prov_tables,
        "betas": betas,
        "frailty": frailty,
        "meta": meta,
    }
    return EstimateResult(parameters=params, diff=[])


def _diff_params(prev: dict[str, Any], curr: dict[str, Any]) -> list[dict[str, Any]]:
    """与上一版本参数表的逐项 diff（provider × cause × segment 危害变化）。"""
    out: list[dict[str, Any]] = []
    prev_prov = (prev or {}).get("providers", {})
    for prov, table in curr.get("providers", {}).items():
        old = prev_prov.get(prov, {})
        for cause, vec in table.get("hazard_by_cause", {}).items():
            old_vec = old.get("hazard_by_cause", {}).get(cause, [0.0] * N_SEGMENTS)
            for s, (nv, ov) in enumerate(zip(vec, old_vec)):
                if abs(nv - ov) > 1e-12:
                    out.append({"provider": prov, "cause": cause, "segment": SEGMENT_LABELS[s], "old": ov, "new": nv})
    return out


def estimate_records(records: Iterable[LeaseRecord], prev: dict[str, Any] | None = None, fit_kw: dict[str, Any] | None = None, **_: Any) -> EstimateResult:
    """拟合 SNT-2 参数；prev 为上一版本参数表时产出 diff。"""
    result = build_parameters(list(records), fit_kw=fit_kw)
    result.diff.extend(_diff_params(prev or {}, result.parameters))
    return result


def main(argv: list[str] | None = None) -> int:
    import datetime as _dt

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--survival-jsonl", nargs="+", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--diff-out", required=True)
    args = parser.parse_args(argv)
    records: list[LeaseRecord] = []
    for path in args.survival_jsonl:
        records.extend(load_jsonl(path))
    prev = None
    out_path = Path(args.out)
    if out_path.exists():
        prev = json.loads(out_path.read_text(encoding="utf-8"))
    result = estimate_records(records, prev=prev)
    result.parameters["updated_at"] = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result.parameters, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    Path(args.diff_out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.diff_out).write_text(json.dumps(result.diff, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
