#!/usr/bin/env python3
"""SNT-4 模型回填/再标定（只读 + 影子先行，不改生产派发参数）。

消费 SNT-2 估计器产出的版本化参数表（h1-params-v{N}.json，与
``lease_params.SEED`` / ``estimate_params()`` 同构）+ survival JSONL
租约观测 + sessions 汇总 JSON（路径全部可注入），输出再标定报告
（Markdown + JSON，只出报告，不改任何生产参数）：

* H2 广义成本派发的危害惩罚 **Φ 新值**（现值 vs 新值 diff + 推导链）；
* RUL 护栏门槛（现行 S(H)>=0.5）、H3 接班分位数（现行 S(H)<0.8）；
* newsvendor 基荷目标（临界分位数 F*=Cu/(Cu+Co)，成本比可注入）；
* Young-Daly tau ≈ sqrt(2*C*M)，Kaggle 排队分布由 survival 记录的
  queue_s 经验分位数进入 tau 矩阵；
* 影子校准曲线（模型预测中断率 vs 实际分箱，偏差 >20% 标红并给出
  Φ 再标定建议——**只写进报告，绝不自动改参**）；
* 参数适配器：输出仿真器 params_v3 兼容结构。

手算核对：核心量（Φ/tau/newsvendor 临界分位）在报告与测试中以
「期望值 vs 模块实际输出」逐项对账，偏差超容差标红。

**上线纪律（写死在本模块 docstring）**：影子观察满 24h 后才允许进入
canary，且 canary 只开**单账号**；评估指标始终是**会话有效运行**
（effective session runtime），不是租约存活本身。本模块只读输入、
只写报告文件，影子先行，不碰生产派发/供给代码路径。

实现只用标准库（仓库 runtime 依赖 stdlib-first），生存函数直接复用
``lease_params`` 的纯函数，核心逻辑全部纯函数可单测、可回放。
"""

from __future__ import annotations

import copy
import json
import math
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lease_params as lp  # noqa: E402

#: 校准红标阈值：|实际-预测|/预测 > 20% 且箱内样本 >= MIN_BIN_N。
CALIBRATION_RED_BIAS = 0.20
MIN_BIN_N = 5
#: 校准分箱数（按预测中断率排序后等频分箱）。
CALIBRATION_BINS = 10

#: 现行生产基线（任务简述口径，可注入覆盖）：
CURRENT_PHI = 1.0                 # H2 危害惩罚 Φ 现值（归一化权重）
CURRENT_RUL_GUARD = 0.5           # RUL 护栏 S(H)>=0.5
CURRENT_TAKEOVER = 0.8            # H3 接班触发 S(H)<0.8
P3_BASELINE_EFFECTIVE_MIN_PER_DAY = 16456.0  # P3 仿真有效吞吐基线（分钟/天）

#: 再标定量的钳制区间（防小样本飞出）。
PHI_SCALE_CLAMP = (0.5, 2.0)
RUL_GUARD_CLAMP = (0.3, 0.9)
TAKEOVER_CLAMP = (0.5, 0.95)

#: 默认可注入成本比（newsvendor）：缺货成本 Cu / 过剩成本 Co。
DEFAULT_COST_UNDERAGE = 3.0
DEFAULT_COST_OVERAGE = 1.0
#: 每次中断损失的有效分钟数默认值（可注入 --interrupt-cost-min）。
DEFAULT_INTERRUPT_COST_MIN = 14.5

SCHEMA_PARAMS_V3 = "params_v3"
SCHEMA_PARAMS_V2_RAW = "h1-params-v2"

#: 退化守卫原因码：任一触发都必须 stale=True 并把原因写进报告（阻断项）。
GUARD_ZERO_HAZARD = "zero_hazard_vector"
GUARD_UNMEASURED = "unmeasured_provider"
GUARD_NO_LEASES = "no_leases"
GUARD_NO_TAU_BASELINE = "no_tau_baseline"
GUARD_NO_DUAL_VECTOR = "missing_dual_vector"
GUARD_ZERO_PRED = "zero_predicted_interruption"
GUARD_EMPTY_CURVE = "empty_calibration_curve"


class ProviderKeyError(ValueError):
    """provider 键无法归一到参数表键（禁止静默默认落 colab）。"""


# —— 薄 IO：三路输入全部路径可注入 ——


def load_params(path: str | Path, *, normalize: bool = True) -> dict[str, Any]:
    """读取 SNT-2 版本化参数表（h1-params-v{N}.json）。

    ``normalize=True``（默认）时先过 SNT-4 消费侧归一化层
    （``adapt_v2_params``）：h1-params-v2 的双向量/frailty 位置在入口处就补齐，
    SEED/v1 形状输入不发生变化（幂等）。
    """
    with open(path, "r", encoding="utf-8") as fh:
        doc = json.load(fh)
    if not isinstance(doc, dict) or "providers" not in doc:
        raise ValueError(f"参数表缺少 providers 字段: {path}")
    return adapt_v2_params(doc) if normalize else doc


def load_survival_jsonl(path: str | Path) -> list[dict[str, Any]]:
    """读取 survival JSONL（每行一条租约观测，字段容错归一）。"""
    records: list[dict[str, Any]] = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            rec["provider"] = normalize_provider_key(
                str(rec.get("provider") or rec.get("backend") or "")
            )
            rec.setdefault("account", rec.get("account") or None)
            dur = rec.get("duration_s")
            if dur is None:
                dur = float(rec.get("ended_at", 0.0)) - float(rec.get("started_at", 0.0))
            rec["duration_s"] = max(0.0, float(dur))
            rec["died"] = str(rec.get("status", "")).lower() in ("lost", "died", "killed")
            rec["busy"] = bool(rec.get("busy", rec.get("idle", 0.0) == 0.0))
            records.append(rec)
    return records


def load_sessions(path: str | Path) -> dict[str, Any]:
    """读取 sessions 汇总 JSON（会话有效运行口径）。"""
    with open(path, "r", encoding="utf-8") as fh:
        doc = json.load(fh)
    if not isinstance(doc, dict):
        raise ValueError(f"sessions 汇总不是 JSON 对象: {path}")
    return doc


def normalize_provider_key(name: str) -> str:
    """provider 键统一走 ``lease_params.normalize_provider()``，但禁止默落 colab。"""
    raw = str(name or "").strip().lower()
    key = lp.normalize_provider(raw)
    if key == lp.PROVIDER_COLAB and not raw.startswith(lp.PROVIDER_COLAB):
        raise ProviderKeyError(
            f"provider 键无法归一: {name!r}（normalize_provider 会默落 colab，消费侧拒绝）"
        )
    return key


def _vec_all_zero(vec: Any) -> bool:
    """危害向量是否退化（空或全零）。"""
    vals = [float(x) for x in (vec or ())]
    return (not vals) or all(v == 0.0 for v in vals)


def provider_guard(provider: str, pdoc: dict | None, *, n_records: int = 0) -> dict:
    """退化守卫（阻断项）：全零危害向量 / measured=false / n_leases==0。"""
    pdoc = pdoc or {}
    idle = pdoc.get("hazard_idle") or pdoc.get("hazard_total") or []
    busy = pdoc.get("hazard_busy") or pdoc.get("hazard_total") or []
    reasons: list[str] = []
    # 原始 h1-params-v2 只有 hazard_total：消费路径读不到 hazard_idle 即会静默退化，
    # 所以「无显式双向量」自身就是一个阻断理由。
    if "hazard_total" in pdoc and "hazard_idle" not in pdoc:
        reasons.append(GUARD_NO_DUAL_VECTOR)
    zero_idle, zero_busy = _vec_all_zero(idle), _vec_all_zero(busy)
    if zero_idle or zero_busy:
        reasons.append(GUARD_ZERO_HAZARD)
    measured = bool(pdoc.get("measured", False))
    if not measured:
        reasons.append(GUARD_UNMEASURED)
    n_leases = int(pdoc.get("n_leases", n_records) or 0)
    if n_leases <= 0:
        reasons.append(GUARD_NO_LEASES)
    return {
        "provider": provider,
        "stale": bool(reasons),
        "reasons": reasons,
        "hazard_idle_all_zero": zero_idle,
        "hazard_busy_all_zero": zero_busy,
        "dual_vector_present": "hazard_idle" in pdoc and "hazard_busy" in pdoc,
        "measured": measured,
        "n_leases": n_leases,
        "shadow_only": True,
    }


def adapt_v2_params(params: dict[str, Any], *, strict_provider: bool = True) -> dict[str, Any]:
    """h1-params-v2 → SNT-4 消费形状的归一化层（不改 SNT-2 契约）。

    1. ``providers[p].hazard_idle = hazard_total``；
       ``hazard_busy = hazard_total × exp(betas[p].busy)``（幂等：已有双向量则不动）；
    2. ``accounts[p][a] = {"frailty": frailty[p][a], "measured": true}``（已有 accounts 则不动）；
    3. provider 键统一归一（strict 时无法归一即报 ``ProviderKeyError``）；
    4. ``tau_s`` 不注入（缺基线由 ``tau_matrix`` 显式标注 ``no_tau_baseline``）；
    5. 归一化元数据写入 ``normalization`` 字段，供报告与守卫引用。
    """
    if not isinstance(params, dict) or "providers" not in params:
        raise ValueError("参数表缺少 providers 字段")
    out = copy.deepcopy(params)
    meta: dict[str, Any] = {
        "applied": False,
        "source_format": params.get("format"),
        "renamed": {},
        "collisions": [],
        "providers": {},
        "frailty_moved": 0,
        "tau_baseline_present": bool(params.get("tau_s")),
    }
    betas = params.get("betas") or {}
    new_providers: dict[str, Any] = {}
    for raw_key, pdoc in (params.get("providers") or {}).items():
        key = normalize_provider_key(raw_key) if strict_provider else raw_key
        if key in new_providers:
            meta["collisions"].append(raw_key)
            raise ProviderKeyError(f"归一后键冲突: {raw_key!r} → {key!r}")
        if key != raw_key:
            meta["renamed"][raw_key] = key
        pdoc = dict(pdoc or {})
        haz_idle = pdoc.get("hazard_idle") or pdoc.get("hazard_total") or []
        haz_busy = pdoc.get("hazard_busy") or []
        busy_mult, mult_src = 1.0, "unchanged"
        if not pdoc.get("hazard_idle") and haz_idle:
            beta = betas.get(raw_key) or betas.get(key) or {}
            if "busy" in beta:
                busy_mult, mult_src = math.exp(float(beta["busy"])), "exp(betas.busy)"
            else:
                mult_src = "missing_betas.busy_default_1.0"
            meta["applied"] = True
        if not haz_busy:
            haz_busy = [float(x) * busy_mult for x in haz_idle]
            meta["applied"] = True
        pdoc["hazard_idle"] = [float(x) for x in haz_idle]
        pdoc["hazard_busy"] = [float(x) for x in haz_busy]
        meta["providers"][key] = {
            "raw_key": raw_key,
            "busy_multiplier": busy_mult,
            "busy_multiplier_source": mult_src,
        }
        new_providers[key] = pdoc
    out["providers"] = new_providers
    if not out.get("accounts"):
        accounts: dict[str, Any] = {}
        for prov, ad in (params.get("frailty") or {}).items():
            pkey = normalize_provider_key(prov) if strict_provider else prov
            row: dict[str, Any] = {}
            for acct, val in (ad or {}).items():
                try:
                    row[acct] = {"frailty": float(val), "measured": True}
                except (TypeError, ValueError):
                    continue
            if row:
                accounts[pkey] = row
                meta["frailty_moved"] += len(row)
        if accounts:
            out["accounts"] = accounts
            meta["applied"] = True
    out["normalization"] = meta
    return out


def _quantile_interp(sorted_qs: list[tuple[float, float]], q: float) -> float | None:
    """在 (分位点, 值) 点集上线性插值；q 越界返回边界值。"""
    pts = sorted((float(p), float(v)) for p, v in sorted_qs)
    if not pts:
        return None
    if q <= pts[0][0]:
        return pts[0][1]
    if q >= pts[-1][0]:
        return pts[-1][1]
    for (p0, v0), (p1, v1) in zip(pts, pts[1:]):
        if p0 <= q <= p1:
            if p1 == p0:
                return v0
            return v0 + (v1 - v0) * (q - p0) / (p1 - p0)
    return pts[-1][1]


# —— Block 3：影子校准曲线 + Φ 再标定（只出报告，不改生产） ——


def predicted_interruption(rec: dict[str, Any], params: dict[str, Any]) -> float:
    """单条租约的模型预测中断率 = 1 - S(duration)（乘账号 frailty）。"""
    prov = normalize_provider_key(rec.get("provider") or lp.PROVIDER_COLAB)
    s = lp.survival_at(
        prov,
        rec.get("account"),
        rec["duration_s"],
        busy=bool(rec.get("busy")),
        params=params,
    )
    return 1.0 - s


def calibration_curve(
    records: list[dict[str, Any]],
    params: dict[str, Any],
    *,
    n_bins: int = CALIBRATION_BINS,
    min_bin_n: int = MIN_BIN_N,
    red_bias: float = CALIBRATION_RED_BIAS,
) -> list[dict[str, Any]]:
    """影子校准曲线：按预测中断率排序等频分箱，箱内实际中断率 vs 预测均值。

    每箱：{bin, n, pred_mean, actual_rate, bias, red}；
    bias = (actual - pred) / pred（pred>0），|bias|>red_bias 且 n>=min_bin_n 标红。
    """
    scored = [(predicted_interruption(r, params), r) for r in records]
    scored.sort(key=lambda t: t[0])
    n = len(scored)
    if n == 0:
        return []
    n_bins = max(1, min(n_bins, n))
    bins: list[dict[str, Any]] = []
    for b in range(n_bins):
        lo = b * n // n_bins
        hi = (b + 1) * n // n_bins
        chunk = scored[lo:hi]
        if not chunk:
            continue
        preds = [p for p, _ in chunk]
        pred_mean = sum(preds) / len(preds)
        actual = sum(1 for _, r in chunk if r.get("died")) / len(chunk)
        bias = (actual - pred_mean) / pred_mean if pred_mean > 0 else None
        red = bias is not None and abs(bias) > red_bias and len(chunk) >= min_bin_n
        pred_zero = pred_mean <= 0.0
        bins.append({
            "bin": b,
            "n": len(chunk),
            "pred_min": min(preds),
            "pred_max": max(preds),
            "pred_mean": pred_mean,
            "actual_rate": actual,
            "bias": bias,
            "red": red,
            # 退化守卫：预测中断≡0 时该箱不得渲染为「无偏差」
            "stale": pred_zero,
            "reason": GUARD_ZERO_PRED if pred_zero else None,
        })
    return bins


def recalibrate_phi(
    curve: list[dict[str, Any]],
    *,
    current_phi: float = CURRENT_PHI,
    clamp: tuple[float, float] = PHI_SCALE_CLAMP,
) -> dict[str, Any]:
    """Φ 再标定：事件加权校准比 ratio = Σ实际死亡 / Σ预测中断，Φ_new = Φ·ratio。

    实际中断多于预测（ratio>1）说明模型低估风险 → 提高 Φ（更厌恶风险派发）；
    反之降低。钳制在 current_phi·clamp 区间。红箱存在时给出再标定建议，
    但**只写进报告，绝不自动改参**。
    """
    chain: list[str] = [
        f"现值 Φ = {current_phi}（H2 广义成本派发危害惩罚，归一化权重）",
        "校准比 ratio = Σ箱内实际死亡数 / Σ箱内 n·pred_mean（事件加权，比逐箱均值更稳）",
    ]
    num = 0.0
    den = 0.0
    for b in curve:
        num += b["n"] * b["actual_rate"]
        den += b["n"] * b["pred_mean"]
    # 退化守卫（阻断项）：无分母 ⇒ 无校准信号，必须 stale 并给 reason，
    # 禁止输出「predicted_interruption≡0 同时 ratio=1.0、stale=False」的伪稳定结论。
    degenerate = den <= 0.0
    if degenerate:
        reason = GUARD_ZERO_PRED if curve else GUARD_EMPTY_CURVE
        chain.append(f"Σn·pred_mean = {den:.3f} ≤ 0（预测中断全零或校准曲线为空）"
                     f" → ratio 不可估，stale=True，reason={reason}，保留现值 Φ")
        return {
            "name": "phi_hazard_penalty",
            "current": current_phi,
            "new": current_phi,
            "diff": 0.0,
            "ratio": None,
            "clamped": False,
            "red_bins": [],
            "suggestion": None,
            "stale": True,
            "reason": reason,
            "shadow_only": True,
            "derivation_chain": chain,
        }
    ratio = num / den
    raw = current_phi * ratio
    lo, hi = clamp[0] * current_phi, clamp[1] * current_phi
    new = min(max(raw, lo), hi)
    clamped = new != raw
    chain.append(f"ratio = {num:.3f} / {den:.3f} = {ratio:.6f}")
    chain.append(f"Φ_raw = {current_phi} × {ratio:.6f} = {raw:.6f}"
                 + (f" → 钳制到 [{lo:.3f}, {hi:.3f}] = {new:.6f}" if clamped else ""))
    red_bins = [b["bin"] for b in curve if b.get("red")]
    suggestion = None
    if red_bins:
        worst = max((b for b in curve if b.get("red")),
                    key=lambda b: abs(b["bias"] or 0.0))
        suggestion = (
            f"红箱 {red_bins}（最大偏差箱 {worst['bin']}，bias={worst['bias']:.1%}）："
            f"建议 Φ 再标定为 {new:.4f}（现值 {current_phi}），影子观察 ≥24h 后 "
            "再按 canary 单账号纪律灰度，只出报告不改生产"
        )
        chain.append(suggestion)
    return {
        "name": "phi_hazard_penalty",
        "current": current_phi,
        "new": new,
        "diff": new - current_phi,
        "ratio": ratio,
        "clamped": clamped,
        "red_bins": red_bins,
        "suggestion": suggestion,
        "stale": False,
        "reason": None,
        "shadow_only": True,
        "derivation_chain": chain,
    }


def recalibrate_rul_guard(
    sessions: dict[str, Any],
    *,
    current: float = CURRENT_RUL_GUARD,
    clamp: tuple[float, float] = RUL_GUARD_CLAMP,
) -> dict[str, Any]:
    """RUL 护栏门槛再标定（影子计算，只出报告）。

    现行 S(H)>=0.5（长会话护栏 45 分钟）。新值取 sessions 汇总里
    「长会话中未被中断的比例」long_survived/long_sessions，钳制到 clamp，
    保留两位小数；无长会话样本时保留现值并记 stale。
    """
    chain = [f"现值 RUL 护栏 S(H)>={current}（H2 广义成本派发的长会话护栏）"]
    long_n = int(sessions.get("long_sessions", 0) or 0)
    long_ok = int(sessions.get("long_survived", 0) or 0)
    stale = long_n <= 0
    raw = (long_ok / long_n) if long_n > 0 else current
    new = round(min(max(raw, clamp[0]), clamp[1]), 2)
    chain.append(f"长会话样本 long_sessions={long_n}, long_survived={long_ok}"
                 + (" → 样本不足，保留现值并标 stale" if stale else
                    f" → 经验未中断比例 = {long_ok}/{long_n} = {raw:.4f}"))
    chain.append(f"钳制到 [{clamp[0]}, {clamp[1]}] 并保留两位小数 → {new}")
    return {
        "name": "rul_guard_threshold",
        "current": current,
        "new": new,
        "diff": new - current,
        "stale": stale,
        "reason": "no_long_sessions" if stale else None,
        "shadow_only": True,
        "derivation_chain": chain,
    }


def recalibrate_takeover(
    records: list[dict[str, Any]],
    params: dict[str, Any],
    *,
    current: float = CURRENT_TAKEOVER,
    clamp: tuple[float, float] = TAKEOVER_CLAMP,
) -> dict[str, Any]:
    """H3 接班分位数再标定（影子计算）。

    现行 S(H)<0.8 触发接班，H=τ（接班建立延迟）。校准因子
    k = 实际存活比例 / 模型预测 S(寿命) 均值；真实 S≈k·模型 S，
    要保持「真实存活 < 目标」才触发，等价模型阈值 q_new = current/k，
    钳制到 clamp。样本不足保留现值并记 stale。
    """
    chain = [f"现值接班分位数 S(H)<{current}（H=各 provider τ，取自参数表 tau_s）"]
    if not records:
        chain.append("生存日志为空 → 保留现值并标 stale")
        return {"name": "takeover_quantile", "current": current, "new": current,
                "diff": 0.0, "stale": True, "reason": GUARD_EMPTY_CURVE,
                "shadow_only": True, "derivation_chain": chain}
    pred_sum = 0.0
    actual_surv = 0.0
    for r in records:
        s = lp.survival_at(normalize_provider_key(r.get("provider") or lp.PROVIDER_COLAB),
                           r.get("account"),
                           r["duration_s"], busy=bool(r.get("busy")), params=params)
        pred_sum += s
        actual_surv += 0.0 if r.get("died") else 1.0
    pred_mean = pred_sum / len(records)
    actual_rate = actual_surv / len(records)
    if pred_mean <= 0.0:
        # 退化守卫：模型 S≡ 0 时 k 不可估，不得拿现值充当信号。
        chain.append("模型预测 S 均值 = 0 → k 不可估，保留现值并标 stale")
        return {"name": "takeover_quantile", "current": current, "new": current,
                "diff": 0.0, "stale": True, "reason": GUARD_ZERO_HAZARD,
                "shadow_only": True, "derivation_chain": chain}
    k = (actual_rate / pred_mean) if pred_mean > 0 else 1.0
    raw = current / k if k > 0 else current
    new = round(min(max(raw, clamp[0]), clamp[1]), 4)
    chain.append(f"n={len(records)}：模型预测 S 均值={pred_mean:.4f}，实际存活率={actual_rate:.4f}，k={k:.6f}")
    chain.append(f"q_new = {current} / k = {raw:.4f} → 钳制到 [{clamp[0]}, {clamp[1]}] = {new}")
    return {
        "name": "takeover_quantile",
        "current": current,
        "new": new,
        "diff": new - current,
        "stale": False,
        "reason": None,
        "shadow_only": True,
        "derivation_chain": chain,
    }


def newsvendor_target(
    sessions: dict[str, Any],
    *,
    cost_underage: float = DEFAULT_COST_UNDERAGE,
    cost_overage: float = DEFAULT_COST_OVERAGE,
) -> dict[str, Any]:
    """newsvendor 基荷目标（影子计算）。

    临界分位数 F* = Cu/(Cu+Co)（成本比可注入）；基荷目标 = 会话有效时长
    分布的 F* 分位（线性插值），并折算成分钟/天（× total_sessions/window_days）。
    """
    cu, co = float(cost_underage), float(cost_overage)
    chain = [f"可注入成本比 Cu={cu}（缺货：损失的有效分钟）, Co={co}（过剩：闲置基荷分钟）",
             f"临界分位数 F* = Cu/(Cu+Co) = {cu}/({cu}+{co}) = {cu / (cu + co):.6f}"]
    f_star = cu / (cu + co)
    qs = sessions.get("effective_duration_quantiles_min") or {}
    pts = [(float(p), float(v)) for p, v in qs.items()]
    per_sess = _quantile_interp(pts, f_star) if pts else None
    total = int(sessions.get("total_sessions", 0) or 0)
    days = float(sessions.get("window_days", 1.0) or 1.0)
    per_day = per_sess * total / days if per_sess is not None and total > 0 else None
    chain.append(f"会话有效时长分位点 {sorted(pts)} → F*={f_star:.4f} 插值 = "
                 + (f"{per_sess:.4f} 分钟/会话" if per_sess is not None else "无分位数据 → stale"))
    if per_day is not None:
        chain.append(f"折算分钟/天 = {per_sess:.4f} × {total}/{days} = {per_day:.2f}")
    return {
        "name": "newsvendor_base_load",
        "critical_quantile": f_star,
        "cost_underage": cu,
        "cost_overage": co,
        "base_load_min_per_session": per_sess,
        "base_load_min_per_day": per_day,
        "stale": per_sess is None,
        "reason": "no_quantile_data" if per_sess is None else None,
        "shadow_only": True,
        "derivation_chain": chain,
    }


def young_daly_tau(cost_min: float, mean_queue_min: float) -> float:
    """Young–Daly 近似：τ ≈ √(2·C·M)，C=单次中断损失有效分钟，M=平均排队分钟。"""
    return math.sqrt(2.0 * max(0.0, float(cost_min)) * max(0.0, float(mean_queue_min)))


def _empirical_quantile(sorted_vals: list[float], q: float) -> float | None:
    if not sorted_vals:
        return None
    pos = q * (len(sorted_vals) - 1)
    lo = int(math.floor(pos))
    hi = min(lo + 1, len(sorted_vals) - 1)
    frac = pos - lo
    return sorted_vals[lo] * (1 - frac) + sorted_vals[hi] * frac


def tau_matrix(
    records: list[dict[str, Any]],
    params: dict[str, Any],
    *,
    interrupt_cost_min: float = DEFAULT_INTERRUPT_COST_MIN,
) -> dict[str, Any]:
    """τ 矩阵：每 provider 的 Young–Daly τ（由 queue_s 经验均值进 M）+
    queue_s 经验分位数（q50/q90，Kaggle 排队分布入口），与现值 tau_s 对账 diff。"""
    tau_s = params.get("tau_s") or {}
    by_prov: dict[str, list[float]] = {}
    for r in records:
        q = r.get("queue_s")
        if q is None:
            continue
        by_prov.setdefault(normalize_provider_key(r.get("provider") or lp.PROVIDER_COLAB),
                           []).append(float(q))
    matrix: dict[str, Any] = {}
    for prov in sorted(set(tau_s) | set(by_prov)):
        qs = sorted(by_prov.get(prov, []))
        m_min = (sum(qs) / len(qs) / 60.0) if qs else 0.0
        yd = young_daly_tau(interrupt_cost_min, m_min)
        baseline = tau_s.get(prov)
        baseline_present = baseline is not None and float(baseline or 0.0) > 0.0
        cur = float(baseline) if baseline_present else None
        q50 = _empirical_quantile(qs, 0.5) if qs else None
        q90 = _empirical_quantile(qs, 0.9) if qs else None
        matrix[prov] = {
            "queue_n": len(qs),
            "queue_q50_s": q50,
            "queue_q90_s": q90,
            "mean_queue_min": m_min,
            "young_daly_tau_s": yd,
            "current_tau_s": cur,
            "baseline_present": baseline_present,
            # 无 tau_s 基线时 diff_s 必须显式 null + reason，绝不渲染为 0 差异
            "diff_s": (yd - cur) if baseline_present else None,
            "diff_reason": None if baseline_present else GUARD_NO_TAU_BASELINE,
            "stale": not baseline_present,
            "shadow_only": True,
        }
    chain = [f"C = {interrupt_cost_min} 分钟/次（可注入 --interrupt-cost-min）",
             "τ_p = √(2·C·M_p)，M_p = 该 provider queue_s 经验均值(分钟)；"
             "Kaggle 等排队分布由 queue_s 经验分位数 q50/q90 进入 τ 矩阵",
             f"无 tau_s 基线的 provider 标 diff_s=null + diff_reason={GUARD_NO_TAU_BASELINE}"]
    return {"interrupt_cost_min": interrupt_cost_min, "matrix": matrix,
            "shadow_only": True, "derivation_chain": chain}


#: params_v3 里只能靠 shadow_only_map 标记的节点（键集被既有契约锁定的容器/纯标量区）。
SHADOW_CONTAINER_KEYS = ("providers", "frailty", "tau_matrix_s")
SHADOW_SCALAR_SECTIONS = ("dispatch", "newsvendor")


def _shadow_only_map(v3: dict[str, Any]) -> dict[str, bool]:
    """枚举无法内联 shadow_only 的子节点（容器/纯标量区），供递归审计用。"""
    marks: dict[str, bool] = {}
    for sec in SHADOW_SCALAR_SECTIONS:
        marks[f"params_v3.{sec}"] = True
        for key in sorted(v3.get(sec) or {}):
            marks[f"params_v3.{sec}.{key}"] = True
    for sec in SHADOW_CONTAINER_KEYS:
        marks[f"params_v3.{sec}"] = True
    for prov in sorted(v3.get("frailty") or {}):
        marks[f"params_v3.frailty.{prov}"] = True
    return marks


def provider_guards(params: dict[str, Any], records: list[dict[str, Any]]) -> dict[str, Any]:
    """逐个 provider 跑退化守卫，并汇总成报告用的 degraded/stale 清单。"""
    seen: dict[str, int] = {}
    for r in records:
        prov = normalize_provider_key(r.get("provider") or lp.PROVIDER_COLAB)
        seen[prov] = seen.get(prov, 0) + 1
    guards = {
        prov: provider_guard(prov, pdoc, n_records=seen.get(prov, 0))
        for prov, pdoc in (params.get("providers") or {}).items()
    }
    stale = sorted(p for p, g in guards.items() if g["stale"])
    return {
        "providers": guards,
        "stale_providers": stale,
        "degraded": bool(stale),
        "shadow_only": True,
    }


def adapt_params_v3(
    params: dict[str, Any],
    phi: dict[str, Any],
    rul: dict[str, Any],
    takeover: dict[str, Any],
    nv: dict[str, Any],
    tau: dict[str, Any],
    *,
    guards: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """参数适配器：汇总再标定结果为仿真器 params_v3 兼容结构（影子产物）。

    加固项：``params_v3`` 内部子项（``dispatch``/``newsvendor``/``providers.*``/
    ``frailty.*``/``baseline``）逐项带 ``shadow_only``；键集被既有契约锁定的
    容器/纯标量区不允许新增兄弟键，改用 ``shadow_only_map`` 逐路径标记。
    """
    guards = guards or {}
    providers: dict[str, Any] = {}
    for prov, pdoc in (params.get("providers") or {}).items():
        g = guards.get(prov) or provider_guard(prov, pdoc)
        reasons = list(g.get("reasons") or [])
        providers[prov] = {
            "hazard_idle": list(pdoc.get("hazard_idle") or []),
            "hazard_busy": list(pdoc.get("hazard_busy") or []),
            "measured": bool(pdoc.get("measured", False)),
            "stale": bool(g.get("stale")),
            "stale_reasons": reasons,
            "shadow_only": True,
        }
    frailty: dict[str, Any] = {}
    for prov, ad in (params.get("accounts") or {}).items():
        frailty[prov] = {
            acct: {
                "frailty": rec.get("frailty"),
                "measured": bool(rec.get("measured", True)),
                "shadow_only": True,
            }
            for acct, rec in (ad or {}).items()
        }
    v3: dict[str, Any] = {
        "schema": SCHEMA_PARAMS_V3,
        "version": 3,
        "shadow_only": True,
        "source_params_version": params.get("version"),
        "dispatch": {
            "phi": phi["new"],
            "rul_guard_survival": rul["new"],
            "takeover_quantile": takeover["new"],
        },
        "newsvendor": {
            "critical_quantile": nv["critical_quantile"],
            "base_load_min_per_session": nv["base_load_min_per_session"],
            "base_load_min_per_day": nv["base_load_min_per_day"],
        },
        "tau_matrix_s": {p: {**m, "shadow_only": True}
                         for p, m in (tau.get("matrix") or {}).items()},
        "providers": providers,
        "frailty": frailty,
        "baseline": {
            "p3_effective_min_per_day": P3_BASELINE_EFFECTIVE_MIN_PER_DAY,
            "shadow_only": True,
        },
    }
    v3["shadow_only_map"] = _shadow_only_map(v3)
    return v3


def run_recalibration(
    params: dict[str, Any],
    records: list[dict[str, Any]],
    sessions: dict[str, Any],
    *,
    current_phi: float = CURRENT_PHI,
    current_rul: float = CURRENT_RUL_GUARD,
    current_takeover: float = CURRENT_TAKEOVER,
    cost_underage: float = DEFAULT_COST_UNDERAGE,
    cost_overage: float = DEFAULT_COST_OVERAGE,
    interrupt_cost_min: float = DEFAULT_INTERRUPT_COST_MIN,
) -> dict[str, Any]:
    """编排：影子校准曲线 → Φ/RUL/接班/newsvendor/τ 矩阵 → params_v3 适配。"""
    curve = calibration_curve(records, params)
    phi = recalibrate_phi(curve, current_phi=current_phi)
    rul = recalibrate_rul_guard(sessions, current=current_rul)
    takeover = recalibrate_takeover(records, params, current=current_takeover)
    nv = newsvendor_target(sessions, cost_underage=cost_underage, cost_overage=cost_overage)
    tau = tau_matrix(records, params, interrupt_cost_min=interrupt_cost_min)
    guards = provider_guards(params, records)
    v3 = adapt_params_v3(params, phi, rul, takeover, nv, tau, guards=guards["providers"])
    return {
        "shadow_only": True,
        "inputs": {
            "params_version": params.get("version"),
            "n_records": len(records),
            "n_sessions": sessions.get("total_sessions"),
        },
        "params_normalization": params.get("normalization"),
        "guards": guards,
        "calibration_curve": curve,
        "items": [phi, rul, takeover, nv],
        "tau_matrix": tau,
        "params_v3": v3,
    }


# —— Block5c 骨架：报告渲染 + CLI 入口（只出报告文件，不改生产） ——


def render_json(result: dict[str, Any]) -> str:
    """再标定结果渲染为 JSON 字符串（报告的机读伴档）。"""
    return json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True)


def render_markdown(result: dict[str, Any]) -> str:
    """再标定结果渲染为 Markdown 报告（影子结论，shadow_only）。"""
    lines = [
        "# SNT-4 再标定报告（影子，shadow_only，不改生产参数）",
        "",
        f"- shadow_only: {result.get('shadow_only')}",
        f"- 输入: params_version={result.get('inputs', {}).get('params_version')}, "
        f"n_records={result.get('inputs', {}).get('n_records')}, "
        f"n_sessions={result.get('inputs', {}).get('n_sessions')}",
        f"- P3 基线有效吞吐: {P3_BASELINE_EFFECTIVE_MIN_PER_DAY} 分钟/天",
        "",
        "## 再标定项（现值 vs 新值 + 推导链）",
        "",
        "| 项 | 现值 | 新值 | diff | stale | reason |",
        "|---|---|---|---|---|---|",
    ]
    for it in result.get("items", []):
        cur = it.get("current", it.get("critical_quantile"))
        new = it.get("new", it.get("base_load_min_per_session"))
        diff = it.get("diff", "")
        lines.append(f"| {it.get('name')} | {cur} | {new} | {diff} | "
                     f"{it.get('stale')} | {it.get('reason') or ''} |")
    lines += ["", "### 推导链", ""]
    for it in result.get("items", []):
        lines.append(f"**{it.get('name')}**")
        for step in it.get("derivation_chain", []):
            lines.append(f"- {step}")
        lines.append("")
    curve = result.get("calibration_curve", [])
    lines += [
        "## 影子校准曲线（模型预测中断率 vs 实际分箱）",
        "",
        "| 箱 | n | 预测均值 | 实际中断率 | 偏差 | 红标 | stale | reason |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for b in curve:
        bias = b.get("bias")
        bias_s = f"{bias:.1%}" if bias is not None else "n/a"
        red = "🟥 RED" if b.get("red") else ""
        lines.append(f"| {b['bin']} | {b['n']} | {b['pred_mean']:.4f} | "
                     f"{b['actual_rate']:.4f} | {bias_s} | {red} | "
                     f"{b.get('stale')} | {b.get('reason') or ''} |")
    phi = next((i for i in result.get("items", []) if i.get("name") == "phi_hazard_penalty"), {})
    if phi.get("suggestion"):
        lines += ["", f"> ⚠️ {phi['suggestion']}"]
    guards = result.get("guards") or {}
    lines += [
        "",
        "## 退化守卫（全零危害向量 / measured=false / n_leases==0）",
        "",
        f"- degraded: {guards.get('degraded')}；stale providers: {guards.get('stale_providers')}",
        "",
        "| provider | measured | n_leases | idle 全零 | busy 全零 | stale | reasons |",
        "|---|---|---|---|---|---|---|",
    ]
    for prov, g in (guards.get("providers") or {}).items():
        lines.append(f"| {prov} | {g.get('measured')} | {g.get('n_leases')} | "
                     f"{g.get('hazard_idle_all_zero')} | {g.get('hazard_busy_all_zero')} | "
                     f"{g.get('stale')} | {','.join(g.get('reasons') or []) or '-'} |")
    norm = result.get("params_normalization") or {}
    if norm:
        lines += [
            "",
            "## 参数归一化层（h1-params-v2 → 消费形状）",
            "",
            f"- applied={norm.get('applied')} source_format={norm.get('source_format')} "
            f"frailty_moved={norm.get('frailty_moved')} "
            f"tau_baseline_present={norm.get('tau_baseline_present')}",
            "",
            "| provider | raw_key | busy 乘子 | 来源 |",
            "|---|---|---|---|",
        ]
        for prov, m in (norm.get("providers") or {}).items():
            lines.append(f"| {prov} | {m.get('raw_key')} | {m.get('busy_multiplier')} | "
                         f"{m.get('busy_multiplier_source')} |")
    tau = result.get("tau_matrix", {})
    lines += [
        "",
        "## τ 矩阵（Young–Daly τ≈√(2·C·M)，queue_s 经验分位数）",
        "",
        f"C = {tau.get('interrupt_cost_min')} 分钟/次；{tau.get('formula', '')}",
        "",
        "| provider | 现行 tau_s | queue_n | q50_s | q90_s | Young–Daly τ_s | diff_s | 基线 |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for prov, m in (tau.get("matrix") or {}).items():
        q50 = m.get("queue_q50_s")
        q90 = m.get("queue_q90_s")
        diff = m.get("diff_s")
        baseline = "有基线" if m.get("baseline_present") else (
            f"无基线（{m.get('diff_reason') or GUARD_NO_TAU_BASELINE}）")
        lines.append(f"| {prov} | {m.get('current_tau_s')} | {m.get('queue_n')} | "
                     f"{'' if q50 is None else round(q50, 1)} | {'' if q90 is None else round(q90, 1)} | "
                     f"{round(m.get('young_daly_tau_s', 0.0), 4)} | "
                     f"{'无基线' if diff is None else round(diff, 4)} | {baseline} |")
    v3 = result.get("params_v3", {})
    lines += [
        "",
        "## params_v3 适配器（影子产物）",
        "",
        f"- schema={v3.get('schema')} version={v3.get('version')} shadow_only={v3.get('shadow_only')}",
        f"- dispatch={v3.get('dispatch')}",
        f"- newsvendor={v3.get('newsvendor')}",
        f"- providers={sorted((v3.get('providers') or {}).keys())}",
        "",
        "只出报告与影子产物，不改生产派发/供给参数；影子 ≥24h 后 canary 单账号，",
        "指标仍是会话有效运行。",
        "",
    ]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    """CLI 入口：读三路输入路径，跑 run_recalibration，写 Markdown+JSON 报告。

    只读输入、只写报告文件（--out-dir），影子先行，不改任何生产参数。
    """
    import argparse

    ap = argparse.ArgumentParser(description="SNT-4 影子再标定（只出报告）")
    ap.add_argument("--params", required=True, help="h1-params-v{N}.json 参数表")
    ap.add_argument("--survival", required=True, help="survival JSONL 租约观测")
    ap.add_argument("--sessions", required=True, help="sessions 汇总 JSON")
    ap.add_argument("--out-dir", required=True, help="报告输出目录（md+json）")
    ap.add_argument("--current-phi", type=float, default=CURRENT_PHI)
    ap.add_argument("--cost-underage", type=float, default=DEFAULT_COST_UNDERAGE)
    ap.add_argument("--cost-overage", type=float, default=DEFAULT_COST_OVERAGE)
    ap.add_argument("--interrupt-cost-min", type=float, default=DEFAULT_INTERRUPT_COST_MIN)
    args = ap.parse_args(argv)

    params = load_params(args.params)
    records = load_survival_jsonl(args.survival)
    sessions = load_sessions(args.sessions)
    result = run_recalibration(
        params, records, sessions,
        current_phi=args.current_phi,
        cost_underage=args.cost_underage,
        cost_overage=args.cost_overage,
        interrupt_cost_min=args.interrupt_cost_min,
    )
    out = Path(args.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    (out / "recalibration-report.md").write_text(render_markdown(result), encoding="utf-8")
    (out / "recalibration-report.json").write_text(render_json(result), encoding="utf-8")
    print(f"shadow report written: {out}/recalibration-report.md (+ .json)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
