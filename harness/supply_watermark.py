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
            count = len(rows)
            bad_rows = sum(1 for row in rows if not isinstance(row, (dict, str)))
            if bad_rows:
                errors.append(f"group[{idx}] 有 {bad_rows} 条非 object agent 行")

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

        attributed = 0
        for name in member_names:
            pool = classify_supply_pool(name)
            observed.add(pool)
            if attributed < count:
                counts[pool] += 1
                attributed += 1

        weights: dict[str, int] = defaultdict(int)
        for name in backend_names:
            pool = classify_supply_pool(name)
            observed.add(pool)
            weights[pool] += 1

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
                    counts[pool] += share
                    assigned += share
                for i in range(extra - assigned):
                    counts[pools[i % len(pools)]] += 1
            else:
                counts[POOL_RESIDENT] += extra
                observed.add(POOL_RESIDENT)

        if not named and count > 0:
            observed.add(POOL_RESIDENT)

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


# ---------------------------------------------------------------------------
# 统一 DB 台账的只读 reader（与 bridge internal/supplyread 同口径）
# ---------------------------------------------------------------------------
#
# bridge 的 writer 把每轮供给水位写进 ``bridge.db`` 的 schema v9
# ``pool_watermark``（每池一行）与 ``supply_alerts``（开/关历史）。keeper 和
# dash 各自独立只读消费这份台账。colab-lab 侧此前只有 relay-status 采样，
# 看不到台账里的真实行；这里补上同一口径的窄 reader：
#
# * 只读打开（``mode=ro&immutable=1``），绝不创建 -wal/-shm，也不改 DB 字节；
# * DB/表/行缺失 => ``no_data``，绝不合成 0；
# * 行存在但 relay 未观测或超过新鲜窗口 => ``stale``，数值省略（UNKNOWN）；
# * 真实 0 是测量值，保留并显示为 0。

STATUS_OK = "ok"
STATUS_NO_DATA = "no_data"
STATUS_STALE = "stale"
STATUS_ERROR = "error"
STATUS_PARTIAL = "partial"
STATUS_MISMATCH = "mismatch"

#: 与 bridge supplyread.DefaultRelayMaxAgeMS 一致（writer 默认 5 分钟）。
DEFAULT_LEDGER_MAX_AGE_S = 300.0
MAX_ALERT_ROWS = 64


def default_bridge_db_path() -> "Path":
    """统一台账默认路径：``BRIDGE_DB`` > colab-lab 状态目录旁的 bridge 状态。"""
    import os
    from pathlib import Path

    env = os.environ.get("BRIDGE_DB")
    if env:
        return Path(env).expanduser()
    try:
        import config

        return config.state_dir().parent / "bridge" / "bridge.db"
    except Exception:  # noqa: BLE001 - CLI 在没装 config 的裸环境也要能跑
        return Path.home() / ".local" / "state" / "bridge" / "bridge.db"


def _open_passive(db_path: Any):
    """严格只读打开 SQLite；缺失/空文件返回 None（no_data，不建库）。"""
    import sqlite3
    from pathlib import Path
    from urllib.parse import quote

    raw = str(db_path or "").strip()
    if not raw:
        return None
    path = Path(raw).expanduser()
    if not path.is_file() or path.stat().st_size == 0:
        return None
    uri = f"file:{quote(str(path.resolve()), safe='/')}?mode=ro&immutable=1"
    conn = sqlite3.connect(uri, uri=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    # 双保险：即使 URI 参数被环境改写，连接也不接受写语句。
    conn.execute("PRAGMA query_only=ON")
    return conn


@dataclass(frozen=True)
class LedgerPool:
    """``pool_watermark`` 最新 epoch 的一行。"""

    pool: str
    observed_at_ms: int
    relay_agents: int
    relay_observed: bool
    provider_active: int = 0
    provider_observed: bool = False
    active_minus_agents: int = 0
    cooldown_until_max: int = 0
    successor_state: str = ""


@dataclass(frozen=True)
class LedgerAlert:
    dedupe_key: str
    rule: str
    object: str
    summary: str
    opened_at_ms: int
    last_seen_at_ms: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "dedupe_key": self.dedupe_key,
            "rule": self.rule,
            "object": self.object,
            "summary": self.summary,
            "opened_at_ms": self.opened_at_ms,
            "last_seen_at_ms": self.last_seen_at_ms,
        }


@dataclass(frozen=True)
class SupplyPoolView:
    """单池新鲜度视图：stale/no_data 时数值字段为 None，绝不填 0。"""

    pool: str
    status: str
    relay_agents: int | None = None
    relay_observed: bool = False
    observed_at_ms: int | None = None
    age_s: int | None = None
    provider_active: int | None = None
    provider_observed: bool = False
    active_minus_agents: int | None = None
    cooldown_until_max: int | None = None
    successor_state: str = ""

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"pool": self.pool, "status": self.status}
        for key in (
            "relay_agents",
            "observed_at_ms",
            "age_s",
            "provider_active",
            "active_minus_agents",
            "cooldown_until_max",
        ):
            value = getattr(self, key)
            if value is not None:
                out[key] = value
        if self.relay_observed:
            out["relay_observed"] = True
        if self.provider_observed:
            out["provider_observed"] = True
        if self.successor_state:
            out["successor_state"] = self.successor_state
        return out


@dataclass(frozen=True)
class LedgerSummary:
    """最新 epoch 的各池台账行 + 当前打开的告警。"""

    available: bool = False
    observed_at_ms: int = 0
    pools: dict[str, LedgerPool] = field(default_factory=dict)
    open_alerts: tuple[LedgerAlert, ...] = ()

    def view(self, pool: str, now: float, max_age_s: float = DEFAULT_LEDGER_MAX_AGE_S) -> SupplyPoolView:
        row = self.pools.get(str(pool))
        if row is None:
            return SupplyPoolView(pool=str(pool), status=STATUS_NO_DATA)
        now_ms = int(float(now) * 1000)
        max_age_ms = int(max(0.0, float(max_age_s)) * 1000) or int(DEFAULT_LEDGER_MAX_AGE_S * 1000)
        age = max(0, (now_ms - row.observed_at_ms) // 1000)
        view = SupplyPoolView(
            pool=row.pool,
            status=STATUS_STALE,
            relay_observed=row.relay_observed,
            observed_at_ms=row.observed_at_ms,
            age_s=age,
        )
        fresh = (now_ms - row.observed_at_ms) <= max_age_ms and (
            now_ms - row.observed_at_ms
        ) >= -60_000
        if not row.relay_observed or not fresh:
            return view
        view = SupplyPoolView(
            pool=row.pool,
            status=STATUS_OK,
            relay_agents=row.relay_agents,
            relay_observed=True,
            observed_at_ms=row.observed_at_ms,
            age_s=age,
            successor_state=row.successor_state,
        )
        if row.provider_observed:
            view = SupplyPoolView(
                **{
                    **view.__dict__,
                    "provider_active": row.provider_active,
                    "provider_observed": True,
                    "active_minus_agents": row.active_minus_agents,
                    "cooldown_until_max": row.cooldown_until_max,
                }
            )
        return view

    def as_dict(
        self,
        now: float,
        max_age_s: float = DEFAULT_LEDGER_MAX_AGE_S,
        pools: Sequence[str] = (POOL_COLAB, POOL_KAGGLE, POOL_RESIDENT),
    ) -> dict[str, Any]:
        return {
            "available": bool(self.available),
            "observed_at_ms": self.observed_at_ms or None,
            "pools": {p: self.view(p, now, max_age_s).as_dict() for p in pools},
            "open_alerts": [a.as_dict() for a in self.open_alerts],
        }


def read_supply_ledger(db_path: Any, now: float | None = None) -> LedgerSummary:
    """只读读取 ``bridge.db`` 的 pool_watermark 最新 epoch + 打开告警。

    缺失 DB/表/行返回 ``LedgerSummary()``；真实读失败抛 sqlite3.Error。
    ``now`` 只用于保持调用签名一致，台账行自带 observed_at_ms。
    """
    del now  # 时间判断交给 view()/freshness，reader 只搬真实行。
    conn = _open_passive(db_path)
    if conn is None:
        return LedgerSummary()
    try:
        tables = {
            str(row[0])
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name IN ('pool_watermark','supply_alerts')"
            )
        }
        if "pool_watermark" not in tables:
            return LedgerSummary()
        pools: dict[str, LedgerPool] = {}
        observed_at = 0
        for row in conn.execute(
            "SELECT observed_at_ms,pool,relay_agents,relay_observed,"
            "provider_active,provider_observed,active_minus_agents,"
            "cooldown_until_max,successor_state FROM pool_watermark "
            "WHERE observed_at_ms=(SELECT MAX(observed_at_ms) FROM pool_watermark) "
            "ORDER BY pool"
        ):
            p = LedgerPool(
                pool=str(row["pool"]),
                observed_at_ms=int(row["observed_at_ms"]),
                relay_agents=int(row["relay_agents"]),
                relay_observed=bool(row["relay_observed"]),
                provider_active=int(row["provider_active"]),
                provider_observed=bool(row["provider_observed"]),
                active_minus_agents=int(row["active_minus_agents"]),
                cooldown_until_max=int(row["cooldown_until_max"]),
                successor_state=str(row["successor_state"] or ""),
            )
            pools[p.pool] = p
            observed_at = max(observed_at, p.observed_at_ms)
        alerts: list[LedgerAlert] = []
        if "supply_alerts" in tables:
            for row in conn.execute(
                "SELECT dedupe_key,rule,object,summary,opened_at_ms,last_seen_at_ms "
                "FROM supply_alerts WHERE state='open' ORDER BY rule,object LIMIT ?",
                (MAX_ALERT_ROWS,),
            ):
                alerts.append(
                    LedgerAlert(
                        dedupe_key=str(row["dedupe_key"]),
                        rule=str(row["rule"]),
                        object=str(row["object"]),
                        summary=str(row["summary"]),
                        opened_at_ms=int(row["opened_at_ms"]),
                        last_seen_at_ms=int(row["last_seen_at_ms"]),
                    )
                )
        return LedgerSummary(
            available=bool(pools),
            observed_at_ms=observed_at,
            pools=pools,
            open_alerts=tuple(alerts),
        )
    finally:
        conn.close()


@dataclass(frozen=True)
class RelayAgentPoolView:
    status: str
    count: int | None = None
    age_s: int | None = None
    observed_at_ms: int | None = None

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"status": self.status}
        for key in ("count", "age_s", "observed_at_ms"):
            value = getattr(self, key)
            if value is not None:
                out[key] = value
        return out


@dataclass(frozen=True)
class RelayAgentsSummary:
    """``relay_agents`` 真实行的只读新鲜度视图（与 bridge 同口径）。"""

    status: str = STATUS_NO_DATA
    by_pool: dict[str, int] = field(default_factory=dict)
    pools: dict[str, RelayAgentPoolView] = field(default_factory=dict)
    total: int = 0
    observed_at_ms: int | None = None
    age_s: int | None = None

    def as_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"status": self.status}
        if self.by_pool:
            out["by_pool"] = dict(self.by_pool)
        if self.pools:
            out["pools"] = {k: v.as_dict() for k, v in self.pools.items()}
        if self.total:
            out["total"] = self.total
        if self.observed_at_ms is not None:
            out["observed_at_ms"] = self.observed_at_ms
        if self.age_s is not None:
            out["age_s"] = self.age_s
        return out


def read_relay_agents(
    db_path: Any,
    now: float | None = None,
    max_age_s: float = DEFAULT_LEDGER_MAX_AGE_S,
) -> RelayAgentsSummary:
    """只读 ``relay_agents`` 行并按池计数；stale 时不给 by_pool。"""
    import json as _json
    import time as _time

    max_age_ms = int(max(0.0, float(max_age_s)) * 1000) or int(
        DEFAULT_LEDGER_MAX_AGE_S * 1000
    )
    now_ms = int(float(now if now is not None else _time.time()) * 1000)
    conn = _open_passive(db_path)
    if conn is None:
        return RelayAgentsSummary()
    try:
        has_table = conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='relay_agents'"
        ).fetchone()[0]
        if not has_table:
            return RelayAgentsSummary()
        aggs: dict[str, dict[str, Any]] = {}
        total = 0
        newest = 0
        for row in conn.execute(
            "SELECT name,last_seen_at,metadata_json FROM relay_agents ORDER BY relay_group_id,name"
        ):
            name = str(row["name"] or "")
            last_seen = int(row["last_seen_at"] or 0)
            try:
                meta = _json.loads(str(row["metadata_json"] or "{}"))
            except ValueError:
                meta = {}
            if not isinstance(meta, dict):
                meta = {}
            pool = str(meta.get("by_pool") or meta.get("pool") or "").strip()
            if not pool:
                pool = classify_supply_pool(name)
            seen = last_seen
            if seen <= 0:
                seen = int(meta.get("observed_at_ms") or 0)
            seen = max(seen, int(meta.get("observed_at_ms") or 0))
            agg = aggs.setdefault(
                pool,
                {"count": 0, "max_observed": 0, "stale_flag": False},
            )
            agg["count"] += 1
            agg["max_observed"] = max(int(agg["max_observed"]), seen)
            freshness = str(meta.get("freshness") or "").strip().lower()
            if freshness in ("stale", "unknown"):
                agg["stale_flag"] = True
            newest = max(newest, seen)
            total += 1
        if total == 0:
            return RelayAgentsSummary()
        age = max(0, (now_ms - newest) // 1000)
        out = RelayAgentsSummary(
            status=STATUS_OK,
            observed_at_ms=newest,
            age_s=age,
        )
        pool_views: dict[str, RelayAgentPoolView] = {}
        by_pool: dict[str, int] = {}
        any_stale = False
        for pool in sorted(aggs):
            agg = aggs[pool]
            at = int(agg["max_observed"])
            page = max(0, (now_ms - at) // 1000)
            fresh = not agg["stale_flag"] and (now_ms - at) <= max_age_ms and (
                now_ms - at
            ) >= -60_000
            if fresh:
                pool_views[pool] = RelayAgentPoolView(
                    status=STATUS_OK,
                    count=int(agg["count"]),
                    age_s=page,
                    observed_at_ms=at,
                )
                by_pool[pool] = int(agg["count"])
            else:
                pool_views[pool] = RelayAgentPoolView(
                    status=STATUS_STALE, age_s=page, observed_at_ms=at
                )
                any_stale = True
        if any_stale:
            return RelayAgentsSummary(
                status=STATUS_STALE,
                pools=pool_views,
                total=total,
                observed_at_ms=newest,
                age_s=age,
            )
        return RelayAgentsSummary(
            status=STATUS_OK,
            by_pool=by_pool,
            pools=pool_views,
            total=total,
            observed_at_ms=newest,
            age_s=age,
        )
    finally:
        conn.close()


def aggregate_supply_status(views: Sequence[SupplyPoolView], error: str = "") -> str:
    """最差状态：error > stale > no_data > ok（部分缺失仍是 no_data）。"""
    if error:
        return STATUS_ERROR
    statuses = {v.status for v in views}
    if STATUS_STALE in statuses:
        return STATUS_STALE
    if STATUS_NO_DATA in statuses:
        return STATUS_NO_DATA
    if STATUS_OK in statuses:
        return STATUS_OK
    return STATUS_NO_DATA


def reconcile_supply_agents(
    ledger: LedgerSummary,
    relay_agents: RelayAgentsSummary,
    now: float,
    max_age_s: float = DEFAULT_LEDGER_MAX_AGE_S,
    pools: Sequence[str] = (POOL_COLAB, POOL_KAGGLE, POOL_RESIDENT),
) -> dict[str, Any]:
    """台账水位 vs relay_agents 真实行的逐池对账。

    只有两侧都新鲜时才比较数值；任一侧 stale/missing 就显式 UNKNOWN，
    不把缺失折成 0，也不把旧值当当前值。"""
    rows: list[dict[str, Any]] = []
    counts: dict[str, int] = {}
    unknown: list[str] = []
    mismatched: list[str] = []
    for pool in pools:
        lv = ledger.view(pool, now, max_age_s)
        rv = relay_agents.pools.get(pool)
        row: dict[str, Any] = {"pool": pool}
        if lv.status == STATUS_OK and rv is not None and rv.status == STATUS_OK:
            left = int(lv.relay_agents or 0)
            right = int(rv.count or 0)
            row.update(
                {
                    "status": STATUS_OK if left == right else STATUS_MISMATCH,
                    "watermark_agents": left,
                    "relay_agents": right,
                    "delta": right - left,
                }
            )
            counts[pool] = left
            if left != right:
                mismatched.append(pool)
        elif lv.status == STATUS_OK or (rv is not None and rv.status == STATUS_OK):
            row["status"] = STATUS_PARTIAL
            if lv.status == STATUS_OK:
                row["watermark_agents"] = int(lv.relay_agents or 0)
                counts[pool] = int(lv.relay_agents or 0)
            if rv is not None and rv.status == STATUS_OK:
                row["relay_agents"] = int(rv.count or 0)
            unknown.append(pool)
        elif lv.status == STATUS_STALE or (rv is not None and rv.status == STATUS_STALE):
            row["status"] = STATUS_STALE
            unknown.append(pool)
        else:
            row["status"] = STATUS_NO_DATA
            unknown.append(pool)
        rows.append(row)
    if mismatched:
        status = STATUS_MISMATCH
    elif any(r["status"] == STATUS_STALE for r in rows):
        status = STATUS_STALE
    elif any(r["status"] == STATUS_PARTIAL for r in rows):
        status = STATUS_PARTIAL
    elif all(r["status"] == STATUS_NO_DATA for r in rows):
        status = STATUS_NO_DATA
    elif any(r["status"] == STATUS_OK for r in rows):
        status = STATUS_OK
    else:
        status = STATUS_NO_DATA
    return {
        "status": status,
        "counts": counts,
        "unknown": unknown,
        "mismatched": mismatched,
        "pools": rows,
    }


def supply_ledger_snapshot(
    db_path: Any,
    now: float | None = None,
    max_age_s: float = DEFAULT_LEDGER_MAX_AGE_S,
    pools: Sequence[str] = (POOL_COLAB, POOL_KAGGLE, POOL_RESIDENT),
) -> dict[str, Any]:
    """keeper/dash 用的只读快照：三池台数 + 真实 agent 行对账。

    永不写 DB、永不发网络请求；真实读失败也折成 status=error 的可见结果，
    不让面板因为台账损坏而整体 500。"""
    import time

    at = float(now if now is not None else time.time())
    try:
        ledger = read_supply_ledger(db_path, at)
        relay_agents = read_relay_agents(db_path, at, max_age_s)
    except Exception as exc:  # noqa: BLE001 - 面板必须可见失败而不是崩
        return {
            "db_path": str(db_path or ""),
            "status": STATUS_ERROR,
            "error": str(exc),
            "counts": {},
            "unknown": list(pools),
        }
    reconcile = reconcile_supply_agents(ledger, relay_agents, at, max_age_s, pools)
    views = [ledger.view(p, at, max_age_s) for p in pools]
    return {
        "db_path": str(db_path or ""),
        "status": reconcile["status"],
        "supply_status": aggregate_supply_status(views),
        "counts": reconcile["counts"],
        "unknown": reconcile["unknown"],
        "mismatched": reconcile["mismatched"],
        "pools": [v.as_dict() for v in views],
        "relay_agents": relay_agents.as_dict(),
        "reconcile": reconcile,
        "open_alerts": [a.as_dict() for a in ledger.open_alerts],
    }


def main(argv: list[str] | None = None) -> int:
    """只读 CLI：relay-status 和/或统一 DB 台账打印一次水位。"""
    import argparse

    parser = argparse.ArgumentParser(description="采样 colab-lab 供给水位（只读）")
    parser.add_argument("--relay-status", default=None, help="relay-status.json 路径")
    parser.add_argument(
        "--db",
        default=None,
        help="统一 bridge.db 路径（缺省 BRIDGE_DB 或 ~/.local/state/bridge/bridge.db）",
    )
    parser.add_argument("--max-age", type=float, default=DEFAULT_LEDGER_MAX_AGE_S, help="台账新鲜窗口秒")
    parser.add_argument("--now", type=float, default=None, help="调试用时间覆盖")
    parser.add_argument("--json", action="store_true", help="输出完整 JSON")
    args = parser.parse_args(argv)
    if not args.relay_status and not args.db:
        parser.error("至少给 --relay-status 或 --db")

    import time

    now = float(args.now) if args.now is not None else time.time()
    result: dict[str, Any] = {"now": now}
    if args.relay_status:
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
        result["relay_status"] = watermark.as_dict()
    if args.db:
        result["ledger"] = supply_ledger_snapshot(
            args.db, now=now, max_age_s=args.max_age
        )
    if args.json:
        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        ledger = result.get("ledger") or {}
        print(
            f"supply ts={int(now)} db={ledger.get('db_path', '-')} "
            f"status={ledger.get('status', '-')} counts={ledger.get('counts', {})} "
            f"unknown={ledger.get('unknown', [])}"
        )
        if "relay_status" in result:
            rs = result["relay_status"]
            print(
                f"relay-status fresh={rs.get('relay_fresh')} "
                f"observed={rs.get('observed_pools') or {}} unknown_groups={rs.get('unknown_groups')}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
