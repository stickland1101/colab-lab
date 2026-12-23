#!/usr/bin/env python3
"""供给水位采样、变薄告警与补台闭环（colab-lab 侧，离线纯函数）。

为什么需要这个模块
------------------
2026-12 的供给事故里，"看起来还有机器"和"relay 真正接受的执行端"多次不是
一回事：provider ``active`` 只证明 runtime 分配成功，不证明 bootstrap 注册、
relay 挂载或 checkout 就绪。bridge 的
``internal/bridgedb/supply_watermark.go`` 因此把 **relay_agents**（relay 实际
接受的 agent 行）作为供给主口径，provider active 只做差值诊断。

本模块把同一口径带到 colab-lab：

* :func:`sample_watermark` 从 ``relay-status.json`` 的 groups 采样各池
  ``relay_agents``；``agents`` 既接受 bridge 侧写出的整数，也接受
  ``/v1/agents`` 风格的真实 agent 行列表。
* **缺失不等于 0**：relay 文件缺失/过期、group 没有 ``agents`` 字段、字段
  类型坏掉，一律记为未知（``relay_agents=None`` / ``relay_observed=False``）。
  ``agents: []`` 且 group 指名了后端才是"测到的 0"。
* :class:`WatermarkState` 保存有界样本与打开的告警；低水位告警按
  "立即 <2 / 持续 10 分钟 <3" 两档打开，恢复才关闭，未知样本不关闭。
* :func:`watermark_inventory` / :func:`replenish_from_watermark` 把水位接回
  已有的 :mod:`supply_policy` 补台决策：有实测行时用实测台数，没有时回退到
  租约可服务数，**绝不回退成 0**。

本模块只读 JSON、不碰网络/凭据；控制器接线见
``harness/rotation_controller.py`` 的 ``_observe_supply_watermark``。
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Iterable, Mapping, Sequence

import supply_policy as sp

#: 与 bridge SupplyPoolFor 同形的池名。未知/本地名字归 resident。
POOL_COLAB = "colab"
POOL_KAGGLE = "kaggle"
POOL_MODELSCOPE = "modelscope"
POOL_RESIDENT = "resident"
POOLS: tuple[str, ...] = (POOL_COLAB, POOL_KAGGLE, POOL_MODELSCOPE, POOL_RESIDENT)

RULE_POOL_AGENTS_LOW = "pool_agents_low"
RULE_RELAY_UNOBSERVED = "relay_unobserved"
ALERT_OPEN = "open"
ALERT_CLOSED = "closed"

#: 样本与告警状态保留上限：tick≈31s 时 120 条≈1h，足够 10/15 分钟窗口。
MAX_WATERMARK_SAMPLES = 120
WATERMARK_RETAIN_S = 2 * 3600.0


def classify_supply_pool(name: Any) -> str:
    """后端/成员名 → 供给池；与 bridge 的启发式一致，未知归 resident。"""
    text = str(name or "").strip().lower()
    if POOL_COLAB in text:
        return POOL_COLAB
    if POOL_KAGGLE in text:
        return POOL_KAGGLE
    if POOL_MODELSCOPE in text:
        return POOL_MODELSCOPE
    return POOL_RESIDENT


@dataclass(frozen=True)
class SupplyPolicy:
    """水位阈值/窗口；默认值来自 bridge supply watermark 的生产参数。"""

    #: <2 台立即告警；<3 台持续 10 分钟告警。
    pool_agents_immediate: int = 2
    pool_agents_low: int = 3
    pool_agents_for_s: float = 10 * 60.0
    #: relay 证据连续缺失多久才报"未观测"（不报成 0 台）。
    relay_unobserved_for_s: float = 15 * 60.0
    #: 样本间隔超过它就不再算连续窗口。
    sample_max_gap_s: float = 15 * 60.0
    #: relay-status.json 的新鲜度上限（控制器会用 RELAY_STATUS_MAX_AGE_S 覆盖）。
    relay_max_age_s: float = 180.0

    def normalized(self) -> "SupplyPolicy":
        return SupplyPolicy(
            pool_agents_immediate=max(0, int(self.pool_agents_immediate)),
            pool_agents_low=max(0, int(self.pool_agents_low)),
            pool_agents_for_s=max(0.0, float(self.pool_agents_for_s)),
            relay_unobserved_for_s=max(0.0, float(self.relay_unobserved_for_s)),
            sample_max_gap_s=max(0.0, float(self.sample_max_gap_s)),
            relay_max_age_s=max(0.0, float(self.relay_max_age_s)),
        )


@dataclass(frozen=True)
class PoolWatermark:
    """单个池的一次测量。``relay_agents=None`` 表示没观测到，不是 0。"""

    pool: str
    relay_agents: int | None = None
    relay_observed: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "pool": self.pool,
            "relay_agents": self.relay_agents,
            "relay_observed": bool(self.relay_observed),
        }

    @classmethod
    def from_dict(cls, pool: str, doc: Any) -> "PoolWatermark":
        row = doc if isinstance(doc, dict) else {}
        agents = row.get("relay_agents")
        if isinstance(agents, bool) or not isinstance(agents, int):
            agents = None
        return cls(
            pool=str(pool),
            relay_agents=agents,
            relay_observed=bool(row.get("relay_observed")) and agents is not None,
        )


@dataclass(frozen=True)
class SupplyWatermark:
    """一次采样：每池 relay_agents + 是否真的观测到。"""

    observed_at: float
    relay_fresh: bool = False
    pools: dict[str, PoolWatermark] = field(default_factory=dict)
    unknown_groups: int = 0
    errors: tuple[str, ...] = ()

    def pool(self, name: str) -> PoolWatermark:
        pool = str(name or "")
        return self.pools.get(pool, PoolWatermark(pool))

    def relay_agents(self, pool: str) -> int | None:
        return self.pool(pool).relay_agents

    def relay_observed(self, pool: str) -> bool:
        return self.pool(pool).relay_observed

    def has_evidence(self, pool: str = POOL_COLAB) -> bool:
        """该池是否有新鲜、真实的 relay 行（缺失/过期一律 False）。"""
        sig = self.pool(pool)
        return bool(self.relay_fresh and sig.relay_observed and sig.relay_agents is not None)

    def observed_pools(self) -> dict[str, int]:
        return {
            name: int(sig.relay_agents)
            for name, sig in sorted(self.pools.items())
            if sig.relay_observed and sig.relay_agents is not None
        }

    def as_dict(self) -> dict[str, Any]:
        return {
            "observed_at": float(self.observed_at),
            "relay_fresh": bool(self.relay_fresh),
            "unknown_groups": int(self.unknown_groups),
            "errors": list(self.errors),
            "pools": {name: sig.as_dict() for name, sig in sorted(self.pools.items())},
            "observed_pools": self.observed_pools(),
        }

    @classmethod
    def from_dict(cls, doc: Any) -> "SupplyWatermark":
        row = doc if isinstance(doc, dict) else {}
        at = row.get("observed_at")
        if isinstance(at, bool) or not isinstance(at, (int, float)):
            at = 0.0
        raw_pools = row.get("pools")
        pools: dict[str, PoolWatermark] = {}
        if isinstance(raw_pools, dict):
            for name, item in raw_pools.items():
                if isinstance(name, str):
                    pools[name] = PoolWatermark.from_dict(name, item)
        errors = row.get("errors")
        unknown = row.get("unknown_groups")
        return cls(
            observed_at=float(at),
            relay_fresh=bool(row.get("relay_fresh")),
            pools=pools,
            unknown_groups=(
                int(unknown) if isinstance(unknown, int) and not isinstance(unknown, bool) else 0
            ),
            errors=tuple(str(e) for e in errors) if isinstance(errors, list) else (),
        )


@dataclass(frozen=True)
class RelayAttribution:
    """relay groups 的台数归属结果；``observed`` 只含真正被指名的池。"""

    agents: dict[str, int] = field(default_factory=dict)
    observed: dict[str, bool] = field(default_factory=dict)
    unknown_groups: int = 0
    errors: tuple[str, ...] = ()


def _string_list(value: Any) -> list[str] | None:
    if value is None:
        return None
    if not isinstance(value, list):
        raise ValueError(f"names 必须是 list，实际 {type(value).__name__}")
    return [str(v) for v in value if isinstance(v, str) and v]


def _row_names(rows: Iterable[Any]) -> list[str]:
    names: list[str] = []
    for row in rows:
        if isinstance(row, str):
            if row:
                names.append(row)
            continue
        if not isinstance(row, dict):
            continue
        name = row.get("backend") or row.get("name") or row.get("id")
        if isinstance(name, str) and name:
            names.append(name)
    return names


def relay_agents_by_pool(groups: Any) -> RelayAttribution:
    """把 relay groups 归属到池。

    * ``agents`` 为 int：按 bridge 算法，members 排序后先各占 1，剩余按
      backends 的池权重分配；无名字的剩余归 resident。
    * ``agents`` 为 list：每个元素是一条真实 agent 行，台数 = 行数；group
      没给 members/backends 时从行里的 backend/name 取名再归属。
    * 字段缺失/类型坏掉：该 group 记为未知，不产生 0，也不标记任何池已观测。
    """
    if not isinstance(groups, list):
        raise ValueError(f"relay groups 必须是 list，实际 {type(groups).__name__}")

    counts: dict[str, int] = defaultdict(int)
    observed: set[str] = set()
    unknown = 0
    errors: list[str] = []

    for idx, group in enumerate(groups):
        if not isinstance(group, dict):
            unknown += 1
            errors.append(f"group[{idx}] 不是 object：未知")
            continue
        if "agents" not in group or group.get("agents") is None:
            unknown += 1
            errors.append(f"group[{idx}] 缺 agents：未知，不按 0 计")
            continue
        raw_agents = group.get("agents")
        if isinstance(raw_agents, bool) or not isinstance(raw_agents, (int, list)):
            unknown += 1
            errors.append(
                f"group[{idx}] agents 类型 {type(raw_agents).__name__}：未知，不按 0 计"
            )
            continue

        rows: list[Any] = []
        if isinstance(raw_agents, int):
            count = max(0, int(raw_agents))
            if raw_agents < 0:
                errors.append(f"group[{idx}] agents={raw_agents} 为负，按 0 行处理")
        else:
            rows = list(raw_agents)
            bad_rows = sum(1 for row in rows if not isinstance(row, (dict, str)))
            if bad_rows:
                # 坏行可能是也可能不是一个真 agent；按 len(rows) 计会高估，
                # 丢掉坏行又会低估。不猜：整个 group 记为未知。
                unknown += 1
                errors.append(
                    f"group[{idx}] 有 {bad_rows} 条非 object/str agent 行：未知，不按行数计"
                )
                continue
            count = len(rows)

        try:
            members = _string_list(group.get("members"))
            backends = _string_list(group.get("backends"))
        except ValueError as exc:
            unknown += 1
            errors.append(f"group[{idx}] {exc}：未知")
            continue

        derived = _row_names(rows)
        if not members and not backends and derived:
            members = derived
            backends = derived

        member_names = sorted(members or [])
        backend_names = list(backends or [])
        named = bool(member_names or backend_names)

        # 本 group 真正拿到 agent 的池。只有它们能标 observed；仅仅出现在
        # members/backends 里但一个 agent 都没分到的池是未知，不是 0。
        touched: set[str] = set()
        attributed = 0
        for name in member_names:
            if attributed >= count:
                break
            pool = classify_supply_pool(name)
            counts[pool] += 1
            touched.add(pool)
            attributed += 1

        weights: dict[str, int] = defaultdict(int)
        for name in backend_names:
            weights[classify_supply_pool(name)] += 1

        extra = count - attributed
        if extra > 0:
            total_weight = sum(weights.values())
            if total_weight > 0:
                # 与 bridge distributeSupplyAgents 一致：先按权重取整，余数
                # 从排序后的第一个池开始轮流 +1（不是全塞给最后一个池）。
                pools = sorted(weights)
                assigned = 0
                for pool in pools:
                    share = extra * weights[pool] // total_weight
                    if share:
                        counts[pool] += share
                        touched.add(pool)
                    assigned += share
                for i in range(extra - assigned):
                    pool = pools[i % len(pools)]
                    counts[pool] += 1
                    touched.add(pool)
            else:
                counts[POOL_RESIDENT] += extra
                touched.add(POOL_RESIDENT)

        if count == 0 and named:
            # 显式 0 且指名了池：这是“测到的 0”，与缺字段/坏行不同。
            touched.update(classify_supply_pool(name) for name in member_names)
            touched.update(classify_supply_pool(name) for name in backend_names)
        elif not named and count > 0:
            touched.add(POOL_RESIDENT)

        named_pools = {classify_supply_pool(name) for name in member_names}
        named_pools.update(classify_supply_pool(name) for name in backend_names)
        unassigned = sorted(named_pools - touched)
        if count > 0 and unassigned:
            errors.append(
                f"group[{idx}] 池 {','.join(unassigned)} 未分到 agent：未知，不按 0 计"
            )
        observed.update(touched)

    known = sorted(observed)
    return RelayAttribution(
        agents={pool: int(counts.get(pool, 0)) for pool in known},
        observed={pool: True for pool in known},
        unknown_groups=unknown,
        errors=tuple(errors),
    )


def sample_watermark(
    groups: Any,
    *,
    now: float,
    updated: Any = None,
    policy: SupplyPolicy | None = None,
) -> SupplyWatermark:
    """采样一次；relay 证据缺失/过期时保留旧计数但标记未观测。"""
    pol = (policy or SupplyPolicy()).normalized()
    fresh = False
    if isinstance(updated, (int, float)) and not isinstance(updated, bool):
        age = float(now) - float(updated)
        fresh = 0.0 <= age <= pol.relay_max_age_s

    try:
        attribution = relay_agents_by_pool(groups)
    except ValueError as exc:
        attribution = RelayAttribution(errors=(str(exc),))

    pools: dict[str, PoolWatermark] = {}
    for name in POOLS:
        if name in attribution.observed:
            pools[name] = PoolWatermark(
                pool=name,
                relay_agents=int(attribution.agents.get(name, 0)),
                relay_observed=fresh,
            )
        else:
            pools[name] = PoolWatermark(pool=name, relay_agents=None, relay_observed=False)

    return SupplyWatermark(
        observed_at=float(now),
        relay_fresh=fresh,
        pools=pools,
        unknown_groups=attribution.unknown_groups,
        errors=attribution.errors,
    )


@dataclass(frozen=True)
class SupplyAlert:
    """一条告警边沿（open/closed），不是每 tick 的重复行。"""

    rule: str
    object: str
    state: str
    marker: str
    summary: str
    observed_at: float

    @property
    def dedupe_key(self) -> str:
        return f"{self.rule}:{self.object}"

    def as_dict(self) -> dict[str, Any]:
        return {
            "rule": self.rule,
            "object": self.object,
            "state": self.state,
            "marker": self.marker,
            "summary": self.summary,
            "observed_at": float(self.observed_at),
            "dedupe_key": self.dedupe_key,
        }


def _marker(rule: str, obj: str, state: str) -> str:
    text = f"SUPPLY-{rule}-{obj}-{state}".upper()
    return "".join(ch if ch.isalnum() or ch in "-_" else "-" for ch in text)


def _streak_start(
    samples: Sequence[SupplyWatermark],
    *,
    max_gap_s: float,
    predicate: Any,
) -> float | None:
    """从最新样本往回走，返回连续满足 predicate 的起点；断档即停。"""
    start: float | None = None
    prev_at: float | None = None
    for item in reversed(samples):
        known, active = predicate(item)
        if not known or not active:
            break
        at = float(item.observed_at)
        if prev_at is not None and prev_at - at > max_gap_s:
            break
        start = at
        prev_at = at
    return start


def evaluate_alerts(
    samples: Sequence[SupplyWatermark],
    *,
    now: float,
    policy: SupplyPolicy | None = None,
    open_alerts: Mapping[str, Any] | None = None,
) -> list[SupplyAlert]:
    """由样本历史推导 open/closed 边沿；未知样本不产生边沿。"""
    pol = (policy or SupplyPolicy()).normalized()
    opens = set(str(k) for k in (open_alerts or {}))
    ordered = sorted(samples, key=lambda item: float(item.observed_at))
    if not ordered:
        return []
    latest = ordered[-1]
    out: list[SupplyAlert] = []

    def decide(
        rule: str,
        obj: str,
        *,
        known: bool,
        active: bool,
        required_s: float,
        summary: str,
        predicate: Any,
    ) -> None:
        if not known:
            return
        key = f"{rule}:{obj}"
        if active:
            if key in opens:
                return
            start = _streak_start(ordered, max_gap_s=pol.sample_max_gap_s, predicate=predicate)
            if start is None or latest.observed_at - start < required_s:
                return
            out.append(
                SupplyAlert(
                    rule=rule,
                    object=obj,
                    state=ALERT_OPEN,
                    marker=_marker(rule, obj, ALERT_OPEN),
                    summary=summary,
                    observed_at=latest.observed_at,
                )
            )
        elif key in opens:
            out.append(
                SupplyAlert(
                    rule=rule,
                    object=obj,
                    state=ALERT_CLOSED,
                    marker=_marker(rule, obj, ALERT_CLOSED),
                    summary=f"{obj} 已恢复：{summary}",
                    observed_at=latest.observed_at,
                )
            )

    for name in POOLS:
        sig = latest.pool(name)
        known = bool(sig.relay_observed and sig.relay_agents is not None)
        agents = int(sig.relay_agents or 0)
        active = agents < pol.pool_agents_low
        required = (
            0.0
            if agents < pol.pool_agents_immediate
            else pol.pool_agents_for_s
        )

        def pool_pred(item: SupplyWatermark, pool: str = name) -> tuple[bool, bool]:
            row = item.pool(pool)
            if not row.relay_observed or row.relay_agents is None:
                return False, False
            return True, int(row.relay_agents) < pol.pool_agents_low

        decide(
            RULE_POOL_AGENTS_LOW,
            name,
            known=known,
            active=active,
            required_s=float(required),
            summary=(
                f"{name} relay_agents={sig.relay_agents}"
                f"（<{pol.pool_agents_immediate} 立即，或 <{pol.pool_agents_low} 持续"
                f"{int(pol.pool_agents_for_s)}s）"
            ),
            predicate=pool_pred,
        )

    def unobserved_pred(item: SupplyWatermark) -> tuple[bool, bool]:
        return True, not item.has_evidence(POOL_COLAB)

    decide(
        RULE_RELAY_UNOBSERVED,
        "supply",
        known=True,
        active=not latest.has_evidence(POOL_COLAB),
        required_s=pol.relay_unobserved_for_s,
        summary=(
            f"colab relay 供给证据缺失/过期（fresh={latest.relay_fresh}）："
            "未知，不按 0 台计"
            if not latest.has_evidence(POOL_COLAB)
            else "colab relay 供给证据已恢复"
        ),
        predicate=unobserved_pred,
    )
    return out


@dataclass
class WatermarkState:
    """可持久化的有界样本 + 打开的告警（控制器写进 rotation.json）。"""

    version: int = 1
    samples: list[SupplyWatermark] = field(default_factory=list)
    open_alerts: dict[str, dict[str, Any]] = field(default_factory=dict)

    @property
    def latest(self) -> SupplyWatermark | None:
        return self.samples[-1] if self.samples else None

    def prune(
        self,
        now: float,
        *,
        retain_s: float = WATERMARK_RETAIN_S,
        max_samples: int = MAX_WATERMARK_SAMPLES,
    ) -> None:
        cutoff = float(now) - max(0.0, float(retain_s))
        self.samples = [s for s in self.samples if float(s.observed_at) >= cutoff]
        if len(self.samples) > max_samples:
            self.samples = self.samples[-max_samples:]

    def observe(
        self, sample: SupplyWatermark, *, policy: SupplyPolicy | None = None
    ) -> list[SupplyAlert]:
        self.samples.append(sample)
        self.prune(sample.observed_at)
        transitions = evaluate_alerts(
            self.samples,
            now=sample.observed_at,
            policy=policy,
            open_alerts=self.open_alerts,
        )
        for alert in transitions:
            if alert.state == ALERT_OPEN:
                self.open_alerts[alert.dedupe_key] = {
                    "opened_at": float(alert.observed_at),
                    "marker": alert.marker,
                    "summary": alert.summary,
                }
            else:
                self.open_alerts.pop(alert.dedupe_key, None)
        return transitions

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": int(self.version),
            "samples": [s.as_dict() for s in self.samples],
            "open_alerts": {k: dict(v) for k, v in sorted(self.open_alerts.items())},
        }

    @classmethod
    def from_dict(cls, doc: Any) -> "WatermarkState":
        if not isinstance(doc, dict):
            return cls()
        raw_samples = doc.get("samples")
        samples = (
            [SupplyWatermark.from_dict(row) for row in raw_samples]
            if isinstance(raw_samples, list)
            else []
        )
        raw_open = doc.get("open_alerts")
        open_alerts = (
            {str(k): dict(v) for k, v in raw_open.items() if isinstance(v, dict)}
            if isinstance(raw_open, dict)
            else {}
        )
        version = doc.get("version")
        return cls(
            version=version if isinstance(version, int) and not isinstance(version, bool) else 1,
            samples=samples,
            open_alerts=open_alerts,
        )


@dataclass(frozen=True)
class WatermarkInventory:
    """水位折算出的有效库存 + 口径来源（是否用了租约回退）。"""

    inventory: sp.EffectiveInventory
    relay_agents: int | None
    relay_observed: bool
    fallback_used: bool
    lease_serviceable: int

    def as_dict(self) -> dict[str, Any]:
        doc = self.inventory.as_dict()
        doc.update(
            {
                "relay_agents": self.relay_agents,
                "relay_observed": bool(self.relay_observed),
                "fallback_used": bool(self.fallback_used),
                "lease_serviceable": int(self.lease_serviceable),
            }
        )
        return doc


def watermark_inventory(
    watermark: SupplyWatermark,
    *,
    floor: int,
    lease_serviceable: int,
    in_flight: int = 0,
    colab_accounts: int = 0,
    reserves: dict[str, Any] | None = None,
    reserve_survival: dict[str, float] | None = None,
    colab_survival: float = 1.0,
) -> WatermarkInventory:
    """把 relay 水位折成补台库存。

    有实测 colab 行时以 relay_agents 为准；没有时回退到租约可服务数，
    绝不把"未观测"当成 0。provider active 不参与这个数。
    """
    signal = watermark.pool(POOL_COLAB)
    observed = bool(signal.relay_observed and signal.relay_agents is not None)
    lease_count = max(0, int(lease_serviceable))
    serviceable = max(0, int(signal.relay_agents)) if observed else lease_count
    inventory = sp.effective_inventory(
        serviceable=serviceable,
        floor=floor,
        reserves=reserves,
        in_flight=in_flight,
        colab_accounts=colab_accounts,
        reserve_survival=reserve_survival,
        colab_survival=colab_survival,
    )
    return WatermarkInventory(
        inventory=inventory,
        relay_agents=signal.relay_agents,
        relay_observed=observed,
        fallback_used=not observed,
        lease_serviceable=lease_count,
    )


def replenish_from_watermark(
    now: float,
    state: sp.SupplyState,
    watermark: SupplyWatermark,
    *,
    floor: int,
    lease_serviceable: int,
    in_flight: int = 0,
    colab_accounts: int = 0,
    reserves: dict[str, Any] | None = None,
    reserve_survival: dict[str, float] | None = None,
    colab_survival: float = 1.0,
    gate: sp.BudgetGate | None = None,
    budgets: dict[str, Any] | None = None,
    usages: dict[str, Any] | None = None,
    lease_hours: float = 1.0,
) -> tuple[WatermarkInventory, list[dict[str, Any]]]:
    """采样 → 有效库存 → 现有补台计划的一条纯函数闭环。"""
    wi = watermark_inventory(
        watermark,
        floor=floor,
        lease_serviceable=lease_serviceable,
        in_flight=in_flight,
        colab_accounts=colab_accounts,
        reserves=reserves,
        reserve_survival=reserve_survival,
        colab_survival=colab_survival,
    )
    plan = sp.replenish_plan(
        now,
        state,
        wi.inventory,
        gate=gate,
        budgets=budgets,
        usages=usages,
        lease_hours=lease_hours,
    )
    return wi, plan


def main(argv: list[str] | None = None) -> int:
    """小型只读 CLI：读 relay-status 打印一次水位（便于现场 smoke）。"""
    import argparse

    parser = argparse.ArgumentParser(description="采样 colab-lab 供给水位")
    parser.add_argument("--relay-status", required=True, help="relay-status.json 路径")
    parser.add_argument("--now", type=float, default=None, help="调试用时间覆盖")
    parser.add_argument("--json", action="store_true", help="输出完整 JSON")
    args = parser.parse_args(argv)

    import time

    now = float(args.now) if args.now is not None else time.time()
    try:
        with open(args.relay_status, encoding="utf-8") as fh:
            doc = json.load(fh)
    except (OSError, ValueError) as exc:
        print(f"读 relay-status 失败：{exc}")
        return 1
    if not isinstance(doc, dict):
        print("relay-status 顶层不是 object")
        return 1
    watermark = sample_watermark(
        doc.get("groups"),
        now=now,
        updated=doc.get("updated"),
    )
    if args.json:
        print(json.dumps(watermark.as_dict(), ensure_ascii=False, indent=2, sort_keys=True))
    else:
        observed = watermark.observed_pools()
        print(
            f"supply ts={int(now)} fresh={watermark.relay_fresh} "
            f"observed={observed or '{}'} unknown_groups={watermark.unknown_groups}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
