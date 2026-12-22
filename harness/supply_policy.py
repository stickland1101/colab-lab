#!/usr/bin/env python3
"""P3-H3 双源补货 + 短命熔断扩展（纯决策层，无网络、无真实创建副作用）。

本模块把 H3 的四块策略收敛到一个可测试的纯决策层：

1. **双源有效库存**：``effective_inventory()`` 把“可服务租约 + 在途 +
   Kaggle/魔搭基荷储备 + Colab 可新开账号”折算成缺口；``replenish_plan()``
   按“基荷空位优先、Colab 新开其次”产出补货计划。
2. **接班生存分位**：``successor_triggered()`` 用 H1 的
   ``lease_params.survival_prob()`` 判 S(H) < 0.8，H 取接班建立延迟实测中位
   （Colab 75s / 魔搭 168s / Kaggle 240s），替代固定提前量。
3. **短命熔断扩展**：``record_death()`` 复用 ``rotation.short_lived_backoff()``
   的 120→600→1800→7200 档位与 3 连休整，把熔断从 Colab 扩展到所有 provider，
   并通过 ``SupplyState`` 持久化。
4. **预算全路径**：``BudgetGate.admit()`` 对补货 / 接班 / 恢复 / 手动 ensure
   四条创建路径统一过分档周限 + 日启动上限 + 全局 8/hr；全局超限**排队不丢弃**，
   手动 ensure 的显式覆盖写入审计日志。

另外提供真实动作面的**护栏纯函数**：

* ``idle_releases()``：空闲 10 分钟释放（释放前确认无在途会话/未 checkpoint 工作）；
* ``warm_cancellations()``：双源储备覆盖 floor 后取消 Colab warm（同样有护栏）。

``evaluate_supply()`` 是唯一入口：``enabled=False`` 时**只写** shadow JSONL
（``{ts, kind, source, account, count, reason, mode:"shadow"}``），不建租约、
不扣预算、不消费全局启动计数；``enabled=True`` 才走真实动作决策。

参数不另造表：熔断档位、短命阈值、全局 8/hr、交接延迟中位、生存阈值全部
从 ``rotation.py`` / ``lease_params.py`` 复用。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

import lease_params as lp
import rotation as rot

HOUR_S = 3600.0
#: 空闲释放阈值（秒）：10 分钟。
IDLE_RELEASE_S = 600.0
#: 接班触发：租约活到接班者就绪的概率低于此值即触发。
SUCCESSOR_SURVIVAL_THRESHOLD = 0.8
#: 全局创建速率上限（次/小时），与 rotation 的默认值同源。
GLOBAL_CREATES_PER_HOUR = rot.DEFAULT_MAX_CREATES_PER_HOUR

#: 补货优先级：基荷空位（Kaggle/魔搭常驻）优先，Colab 新开其次。
REPLENISH_PRIORITY: tuple[str, ...] = (
    lp.PROVIDER_KAGGLE,
    lp.PROVIDER_MODELSCOPE,
    lp.PROVIDER_COLAB,
)

#: 四条创建路径（BudgetGate 统一口径）。
CREATE_KINDS: tuple[str, ...] = ("replenish", "successor", "recover", "manual")


# ── 通用工具 ────────────────────────────────────────────────────────────────


def _provider(name: str | None) -> str:
    return lp.normalize_provider(name or "")


def _get(obj: Any, key: str, default: Any = None) -> Any:
    if isinstance(obj, dict):
        return obj.get(key, default)
    return getattr(obj, key, default)


def acct_key(provider: str, account: str | None) -> str:
    """账号状态的持久化键：provider + account（跨 provider 不串号）。"""
    return f"{_provider(provider)}:{account or ''}"


def default_state_dir() -> Path:
    try:
        import config as _config

        return Path(_config.state_dir())
    except Exception:  # pragma: no cover - 脱离包单独 import
        return Path.home() / ".local" / "state" / "colab-lab"


def _registered_path(legacy_env: str, accessor: str) -> Path | None:
    raw = os.environ.get(legacy_env)
    if raw:
        return Path(raw).expanduser()
    try:
        import config as _config

        value = getattr(_config, accessor)()
        return Path(value) if value else None
    except Exception:  # pragma: no cover - 脱离包单独 import
        return None


def default_shadow_path() -> Path:
    configured = _registered_path("COLAB_SUPPLY_SHADOW_FILE", "supply_shadow_file")
    if configured is not None:
        return configured
    return default_state_dir() / "supply-shadow.jsonl"


def default_state_path() -> Path:
    configured = _registered_path("COLAB_SUPPLY_STATE_FILE", "supply_state_file")
    if configured is not None:
        return configured
    return default_state_dir() / "supply-state.json"


def _append_jsonl(path: str | Path, records: Iterable[dict[str, Any]]) -> int:
    rows = list(records)
    if not rows:
        return 0
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
    return len(rows)


# ── 1. 接班生存分位 ─────────────────────────────────────────────────────────


def successor_horizon_s(provider: str | None) -> float:
    """接班建立延迟 H（秒）：Colab 75 / 魔搭 168 / Kaggle 240（H1 参数表）。"""
    p = _provider(provider)
    return float(lp.SEED_TAU_S.get(p, lp.SEED_TAU_S[lp.PROVIDER_COLAB]))


def successor_survival(
    provider: str,
    account: str | None,
    age_s: float,
    busy: bool = False,
    *,
    horizon_s: float | None = None,
    params: dict | None = None,
) -> float:
    """S(H)：已知活到 ``age_s`` 后，再撑过接班建立延迟的概率。"""
    h = successor_horizon_s(provider) if horizon_s is None else float(horizon_s)
    return lp.survival_prob(provider, account, age_s, busy, h, params)


def successor_triggered(
    provider: str,
    account: str | None,
    age_s: float,
    busy: bool = False,
    *,
    horizon_s: float | None = None,
    threshold: float = SUCCESSOR_SURVIVAL_THRESHOLD,
    params: dict | None = None,
) -> bool:
    """接班触发：S(H) < threshold（默认 0.8）。"""
    if threshold <= 0:
        return True
    if threshold >= 1:
        return False
    return successor_survival(
        provider, account, age_s, busy, horizon_s=horizon_s, params=params
    ) < float(threshold)


# ── 2. 可持久化状态（熔断档位 / 连续短命 / 全局创建时间戳 / 排队）───────────


@dataclass
class SupplyState:
    """H3 策略状态：原子写 JSON，重启不丢。

    * ``accounts``：``provider:account`` → 连续短命次数 / 熔断截止 / 最近死亡；
    * ``creates``：全局创建时间戳环（最近 1 小时，供 8/hr 判定）；
    * ``queued``：跨账号合计超限时的排队（下一窗口放行，不丢弃）；
    * ``audit``：手动 ensure 显式覆盖的审计日志；
    * ``idle_since``：租约 id → 最近一次观察到空闲的时刻（10 分钟释放）。
    """

    version: int = 1
    accounts: dict[str, dict[str, Any]] = field(default_factory=dict)
    creates: list[float] = field(default_factory=list)
    queued: list[dict[str, Any]] = field(default_factory=list)
    audit: list[dict[str, Any]] = field(default_factory=list)
    idle_since: dict[str, float] = field(default_factory=dict)

    def prune(self, now: float, window_s: float = HOUR_S) -> None:
        """丢掉窗口外的创建时间戳（8/hr 只看最近 1 小时）。"""
        horizon = float(now) - float(window_s)
        self.creates = [float(t) for t in self.creates if float(t) > horizon]

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": int(self.version),
            "accounts": self.accounts,
            "creates": self.creates,
            "queued": self.queued,
            "audit": self.audit,
            "idle_since": self.idle_since,
        }

    @classmethod
    def from_dict(cls, doc: Any) -> "SupplyState":
        if not isinstance(doc, dict):
            return cls()
        accounts = doc.get("accounts")
        queued = doc.get("queued")
        audit = doc.get("audit")
        idle = doc.get("idle_since")
        return cls(
            version=int(doc.get("version") or 1),
            accounts={str(k): v for k, v in (accounts or {}).items() if isinstance(v, dict)},
            creates=[float(t) for t in (doc.get("creates") or []) if _is_number(t)],
            queued=[dict(v) for v in (queued or []) if isinstance(v, dict)],
            audit=[dict(v) for v in (audit or []) if isinstance(v, dict)],
            idle_since={
                str(k): float(v) for k, v in (idle or {}).items() if _is_number(v)
            },
        )

    @classmethod
    def load(cls, path: str | Path | None = None) -> "SupplyState":
        p = Path(path) if path is not None else default_state_path()
        try:
            doc = json.loads(p.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return cls()
        return cls.from_dict(doc)

    def save(self, path: str | Path | None = None) -> Path:
        """原子替换：tmp + ``os.replace``（同目录，避免跨设备 rename）。"""
        p = Path(path) if path is not None else default_state_path()
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_text(
            json.dumps(self.to_dict(), ensure_ascii=False, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, p)
        return p


def _is_number(value: Any) -> bool:
    try:
        float(value)
        return True
    except (TypeError, ValueError):
        return False


# ── 3. 预算全路径（补货 / 接班 / 恢复 / 手动 ensure）────────────────────────


@dataclass
class BudgetDecision:
    status: str  # allowed / queued / denied
    kind: str
    account: str = ""
    source: str = ""
    count: int = 0
    granted: int = 0
    reason: str = ""
    queued: int = 0
    manual: bool = False

    @property
    def allowed(self) -> bool:
        return self.status == "allowed"

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "kind": self.kind,
            "account": self.account,
            "source": self.source,
            "count": int(self.count),
            "granted": int(self.granted),
            "reason": self.reason,
            "queued": int(self.queued),
            "manual": bool(self.manual),
        }


@dataclass
class BudgetGate:
    """四条创建路径共用的预算门。

    * 分档周限：``budget.max_hours_7d``；
    * 日启动上限：``budget.max_starts_24h``（顺带核 24h 时长）；
    * 全局 ``8/hr``：``state.creates`` 最近 1 小时时间戳；超限返回 ``queued``
      并写进 ``state.queued``，下一窗口由 ``release_queued()`` 放行；
    * 手动 ensure：显式覆盖预算，但必须写 ``state.audit``。
    """

    max_creates_per_hour: int = GLOBAL_CREATES_PER_HOUR

    @classmethod
    def from_config(cls, cfg: Any) -> "BudgetGate":
        cap = int(getattr(cfg, "max_creates_per_hour", GLOBAL_CREATES_PER_HOUR) or 0)
        return cls(max_creates_per_hour=cap)

    def admit(
        self,
        state: SupplyState,
        now: float,
        *,
        kind: str,
        account: str = "",
        source: str = "",
        budget: Any = None,
        usage: Any = None,
        count: int = 1,
        lease_hours: float = 1.0,
        manual: bool = False,
        consume: bool = True,
    ) -> BudgetDecision:
        """返回 allowed / queued / denied；``consume=False`` 只预演不落账。"""
        if kind not in CREATE_KINDS:
            raise ValueError(f"未知创建路径 {kind!r}，应为 {CREATE_KINDS}")
        n = max(0, int(count))
        if n == 0:
            return BudgetDecision("allowed", kind, account, source, 0, 0, "无需创建")
        is_manual = bool(manual or kind == "manual")
        if is_manual:
            if consume:
                state.audit.append(
                    {
                        "ts": float(now),
                        "kind": kind,
                        "account": account,
                        "source": source,
                        "count": n,
                        "reason": "manual ensure 显式覆盖预算（已审计）",
                    }
                )
            return BudgetDecision(
                "allowed",
                kind,
                account,
                source,
                n,
                n,
                "manual ensure 显式覆盖（审计留痕）",
                manual=True,
            )
        # 分档周限 + 日启动上限 + 24h 时长。
        if budget is not None:
            starts_cap = int(_get(budget, "max_starts_24h", 0) or 0)
            starts_used = int(_get(usage, "starts_24h", 0) or 0)
            if starts_cap > 0 and starts_used + n > starts_cap:
                return BudgetDecision(
                    "denied",
                    kind,
                    account,
                    source,
                    n,
                    0,
                    f"日启动上限：已用 {starts_used} + {n} > {starts_cap}",
                )
            for attr, usage_attr, label in (
                ("max_hours_24h", "hours_24h", "24h"),
                ("max_hours_7d", "hours_7d", "7d"),
            ):
                cap = float(_get(budget, attr, 0.0) or 0.0)
                used = float(_get(usage, usage_attr, 0.0) or 0.0)
                need = used + n * max(0.0, float(lease_hours))
                if cap > 0 and need > cap + 1e-9:
                    return BudgetDecision(
                        "denied",
                        kind,
                        account,
                        source,
                        n,
                        0,
                        f"{label}时长不足：已用 {used:.2f}h + {n}x{lease_hours:.2f}h > {cap:.2f}h",
                    )
        # 全局 8/hr：超限排队，下一窗口放行（不丢动作）。
        state.prune(now)
        cap = int(self.max_creates_per_hour or 0)
        used = len(state.creates)
        grant = n
        if cap > 0 and used + n > cap:
            grant = max(0, cap - used)
        queued = n - grant
        if consume and grant:
            state.creates.extend([float(now)] * grant)
        if queued:
            if consume:
                state.queued.append(
                    {
                        "ts": float(now),
                        "not_before": self._next_window(state, now),
                        "kind": kind,
                        "account": account,
                        "source": source,
                        "count": int(queued),
                    }
                )
            return BudgetDecision(
                "queued",
                kind,
                account,
                source,
                n,
                grant if consume else grant,
                f"全局 {cap}/hr：已用 {used}，本轮放行 {grant}，排队 {queued}",
                queued=queued,
            )
        return BudgetDecision(
            "allowed",
            kind,
            account,
            source,
            n,
            n,
            f"放行（全局 {used}/{cap if cap > 0 else '∞'}）",
        )

    @staticmethod
    def _next_window(state: SupplyState, now: float) -> float:
        if state.creates:
            return min(float(t) for t in state.creates) + HOUR_S
        return float(now) + HOUR_S


# ── 4. 短命熔断扩展（全 provider + 持久化）──────────────────────────────────


def record_death(
    state: SupplyState,
    provider: str,
    account: str | None,
    lifetime_s: float | None,
    now: float,
) -> dict[str, Any]:
    """记录一次租约死亡，返回该账号的熔断条目。

    复用 ``rotation.is_short_lived`` / ``rotation.short_lived_backoff``：
    短命（<1800s 或未知）按 120→600→1800→7200 递增，连续 3 次起至少 7200s；
    活够 1800s 的正常死亡把连续短命计数清零（不熔断）。
    """
    key = acct_key(provider, account)
    entry = state.accounts.setdefault(
        key,
        {
            "provider": _provider(provider),
            "account": account or "",
            "failures": 0,
            "circuit_until": 0.0,
            "last_death_at": 0.0,
            "last_lifetime_s": None,
        },
    )
    short = rot.is_short_lived(lifetime_s)
    if short:
        failures = int(entry.get("failures") or 0) + 1
        delay = rot.short_lived_backoff(failures)
        entry.update(
            failures=failures,
            circuit_until=float(now) + float(delay),
            last_death_at=float(now),
            last_lifetime_s=lifetime_s,
            short_lived=True,
        )
    else:
        entry.update(
            failures=0,
            circuit_until=0.0,
            last_death_at=float(now),
            last_lifetime_s=lifetime_s,
            short_lived=False,
        )
    return entry


def circuit_open(
    state: SupplyState, provider: str, account: str | None, now: float
) -> bool:
    entry = state.accounts.get(acct_key(provider, account)) or {}
    return float(entry.get("circuit_until") or 0.0) > float(now)


def circuit_remaining_s(
    state: SupplyState, provider: str, account: str | None, now: float
) -> float:
    entry = state.accounts.get(acct_key(provider, account)) or {}
    return max(0.0, float(entry.get("circuit_until") or 0.0) - float(now))


def short_lived_failures(state: SupplyState, provider: str, account: str | None) -> int:
    entry = state.accounts.get(acct_key(provider, account)) or {}
    return int(entry.get("failures") or 0)


def reset_circuit(state: SupplyState, provider: str, account: str | None) -> None:
    entry = state.accounts.get(acct_key(provider, account))
    if entry is not None:
        entry.update(failures=0, circuit_until=0.0, short_lived=False)


# ── 5. 双源有效库存 + 补货计划 ──────────────────────────────────────────────


@dataclass
class EffectiveInventory:
    """有效库存：可服务 + 在途 + **生存概率加权**的基荷储备 + Colab 可新开。

    ``reserves`` 保存原始条数，``reserve_survival`` 保存各源“活到接班”的
    概率权重；有效库存按 ``count * survival`` 折算，避免把随时会死的基荷
    当成满额供给。
    """

    serviceable: int = 0
    floor: int = 0
    in_flight: int = 0
    reserves: dict[str, int] = field(default_factory=dict)
    reserve_survival: dict[str, float] = field(default_factory=dict)
    colab_accounts: int = 0
    colab_survival: float = 1.0

    def survival(self, provider: str) -> float:
        p = _provider(provider)
        try:
            value = float(self.reserve_survival.get(p, 1.0))
        except (TypeError, ValueError):
            value = 1.0
        return min(1.0, max(0.0, value))

    def weighted(self, provider: str) -> int:
        """某基荷源的加权可补位数（向下取整，保守）。"""
        raw = max(0, int(self.reserves.get(_provider(provider), 0)))
        return int(raw * self.survival(provider) + 1e-9)

    @property
    def deficit(self) -> int:
        """毛缺口：floor 减去已可服务与在途（储备/Colab 作为补货来源另算）。"""
        return max(0, int(self.floor) - int(self.serviceable) - int(self.in_flight))

    @property
    def reserve_total(self) -> int:
        return sum(max(0, int(v)) for v in self.reserves.values())

    @property
    def reserve_weighted(self) -> float:
        return sum(
            max(0, int(v)) * self.survival(p) for p, v in self.reserves.items()
        )

    @property
    def colab_weighted(self) -> float:
        return max(0, int(self.colab_accounts)) * min(
            1.0, max(0.0, float(self.colab_survival))
        )

    @property
    def effective_total(self) -> float:
        return (
            float(self.serviceable)
            + float(self.in_flight)
            + self.reserve_weighted
            + self.colab_weighted
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "serviceable": int(self.serviceable),
            "floor": int(self.floor),
            "in_flight": int(self.in_flight),
            "reserves": {str(k): int(v) for k, v in self.reserves.items()},
            "reserve_total": self.reserve_total,
            "reserve_survival": {
                str(k): self.survival(k) for k in self.reserves
            },
            "reserve_weighted": round(self.reserve_weighted, 6),
            "colab_accounts": int(self.colab_accounts),
            "colab_survival": round(float(self.colab_survival), 6),
            "colab_weighted": round(self.colab_weighted, 6),
            "deficit": self.deficit,
            "effective_total": round(self.effective_total, 6),
            "coverage": (
                1.0
                if int(self.floor) <= 0
                else min(1.0, float(self.effective_total) / float(self.floor))
            ),
        }


def effective_inventory(
    *,
    serviceable: int,
    floor: int,
    reserves: dict[str, Any] | None = None,
    in_flight: int = 0,
    colab_accounts: int = 0,
    reserve_survival: dict[str, float] | None = None,
    colab_survival: float = 1.0,
) -> EffectiveInventory:
    """把双源供给折算成同一口径的**生存概率加权**有效库存（纯函数）。

    ``reserves`` 既支持 ``{provider: count}``，也支持
    ``{provider: {"count": n, "survival": p}}``；``reserve_survival`` 可再按
    provider 覆盖权重。权重截断到 ``[0, 1]``，缺省 1.0（兼容旧调用）。
    """
    normalized: dict[str, int] = {}
    weights: dict[str, float] = {}
    for name, value in (reserves or {}).items():
        p = _provider(name)
        if isinstance(value, dict):
            count = int(value.get("count") or 0)
            surv = value.get("survival", 1.0)
        else:
            count = int(value or 0)
            surv = 1.0
        normalized[p] = normalized.get(p, 0) + max(0, count)
        try:
            weights[p] = min(1.0, max(0.0, float(surv)))
        except (TypeError, ValueError):
            weights[p] = 1.0
    for name, value in (reserve_survival or {}).items():
        p = _provider(name)
        try:
            weights[p] = min(1.0, max(0.0, float(value)))
        except (TypeError, ValueError):
            weights[p] = 1.0
    try:
        colab_w = min(1.0, max(0.0, float(colab_survival)))
    except (TypeError, ValueError):
        colab_w = 1.0
    return EffectiveInventory(
        serviceable=max(0, int(serviceable)),
        floor=max(0, int(floor)),
        in_flight=max(0, int(in_flight)),
        reserves=normalized,
        reserve_survival=weights,
        colab_accounts=max(0, int(colab_accounts)),
        colab_survival=colab_w,
    )


def replenish_plan(
    now: float,
    state: SupplyState,
    inventory: EffectiveInventory | dict[str, Any],
    *,
    gate: BudgetGate | None = None,
    budgets: dict[str, Any] | None = None,
    usages: dict[str, Any] | None = None,
    lease_hours: float = 1.0,
) -> list[dict[str, Any]]:
    """按优先级产出补货计划：基荷空位 → Colab 新开；含预算预演。

    只做决策，不消费任何状态；``gate`` 传 None 时不做预算预演。
    """
    inv = (
        inventory
        if isinstance(inventory, EffectiveInventory)
        else effective_inventory(
            serviceable=int(inventory.get("serviceable") or 0),
            floor=int(inventory.get("floor") or 0),
            reserves=inventory.get("reserves") or {},
            in_flight=int(inventory.get("in_flight") or 0),
            colab_accounts=int(inventory.get("colab_accounts") or 0),
            reserve_survival=inventory.get("reserve_survival") or {},
            colab_survival=float(inventory.get("colab_survival") or 1.0),
        )
    )
    deficit = inv.deficit
    if deficit <= 0:
        return []
    out: list[dict[str, Any]] = []
    remaining = deficit
    # 预算预演用影子副本累计放行量：同一轮计划内 8/hr 判定是累计的，
    # 但绝不写回真实 state。
    preview = (
        SupplyState(
            version=state.version,
            accounts=state.accounts,
            creates=list(state.creates),
            queued=list(state.queued),
            audit=state.audit,
            idle_since=state.idle_since,
        )
        if gate is not None
        else None
    )
    for provider in REPLENISH_PRIORITY:
        if remaining <= 0:
            break
        if provider == lp.PROVIDER_COLAB:
            take = min(remaining, int(inv.colab_weighted + 1e-9))
            if take <= 0:
                continue
            reason = "基荷加权库存不足，Colab 新开补位"
        else:
            take = min(remaining, inv.weighted(provider))
            if take <= 0:
                continue
            reason = f"{provider} 基荷空位优先补位（加权 {inv.weighted(provider)}）"
        item: dict[str, Any] = {
            "ts": float(now),
            "kind": "replenish",
            "source": provider,
            "account": "",
            "count": int(take),
            "reason": reason,
            "status": "planned",
            "granted": int(take),
        }
        if gate is not None:
            decision = gate.admit(
                preview,
                now,
                kind="replenish",
                source=provider,
                budget=(budgets or {}).get(provider),
                usage=(usages or {}).get(provider),
                count=take,
                lease_hours=lease_hours,
                consume=False,
            )
            if decision.granted:
                preview.creates.extend([float(now)] * int(decision.granted))
            item["status"] = decision.status
            item["granted"] = int(decision.granted)
            item["reason"] = f"{reason}；{decision.reason}"
        out.append(item)
        remaining -= take
    if remaining > 0:
        out.append(
            {
                "ts": float(now),
                "kind": "replenish",
                "source": "none",
                "account": "",
                "count": 0,
                "reason": (
                    f"缺口 {deficit}，加权双源仅覆盖 {deficit - remaining}，"
                    f"剩余 {remaining} 无可用来源"
                ),
                "status": "denied",
                "granted": 0,
            }
        )
    return out


# ── 6. 影子 / 真实动作入口 + 排队放行 ───────────────────────────────────────


def evaluate_supply(
    now: float,
    state: SupplyState,
    inventory: EffectiveInventory | dict[str, Any],
    *,
    enabled: bool = False,
    gate: BudgetGate | None = None,
    shadow_path: str | Path | None = None,
    budgets: dict[str, Any] | None = None,
    usages: dict[str, Any] | None = None,
    lease_hours: float = 1.0,
    write_shadow: bool = True,
) -> dict[str, Any]:
    """H3 唯一入口：影子模式只写日志；启用后才消费预算/全局计数。

    ``enabled=False``：对每个补货决策写一行 shadow JSONL，
    ``{ts, kind, source, account, count, reason, mode:"shadow"}``；
    **不**扣预算、**不**进全局 8/hr 计数、**不**建租约。
    """
    g = gate or BudgetGate()
    plan = replenish_plan(
        now,
        state,
        inventory,
        gate=g,
        budgets=budgets,
        usages=usages,
        lease_hours=lease_hours,
    )
    if not enabled:
        records = []
        for item in plan:
            records.append(
                {
                    "ts": float(now),
                    "kind": "replenish",
                    "source": str(item.get("source") or ""),
                    "account": str(item.get("account") or ""),
                    "count": int(item.get("count") or 0),
                    "reason": str(item.get("reason") or ""),
                    "mode": "shadow",
                }
            )
        if write_shadow:
            _append_jsonl(shadow_path or default_shadow_path(), records)
        return {
            "mode": "shadow",
            "enabled": False,
            "actions": plan,
            "shadow": records,
            "consumed": False,
        }
    actions: list[dict[str, Any]] = []
    for item in plan:
        if int(item.get("count") or 0) <= 0:
            actions.append(dict(item))
            continue
        decision = g.admit(
            state,
            now,
            kind="replenish",
            source=str(item.get("source") or ""),
            account=str(item.get("account") or ""),
            budget=(budgets or {}).get(str(item.get("source") or "")),
            usage=(usages or {}).get(str(item.get("source") or "")),
            count=int(item.get("count") or 0),
            lease_hours=lease_hours,
            consume=True,
        )
        row = dict(item)
        row.update(status=decision.status, granted=decision.granted, reason=decision.reason)
        actions.append(row)
    return {
        "mode": "live",
        "enabled": True,
        "actions": actions,
        "shadow": [],
        "consumed": True,
    }


def release_queued(
    state: SupplyState,
    now: float,
    *,
    gate: BudgetGate | None = None,
) -> list[dict[str, Any]]:
    """到窗口的排队项放行（跨账号合计超限时排队不丢弃）。"""
    g = gate or BudgetGate()
    due: list[dict[str, Any]] = []
    keep: list[dict[str, Any]] = []
    for entry in state.queued:
        try:
            due_at = float(entry.get("not_before") or 0.0)
        except (TypeError, ValueError):
            due_at = 0.0
        (due if due_at <= float(now) else keep).append(entry)
    state.queued = keep
    out: list[dict[str, Any]] = []
    for entry in due:
        kind = str(entry.get("kind") or "replenish")
        decision = g.admit(
            state,
            now,
            kind=kind if kind in CREATE_KINDS else "replenish",
            account=str(entry.get("account") or ""),
            source=str(entry.get("source") or ""),
            count=int(entry.get("count") or 1),
            consume=True,
        )
        out.append(decision.as_dict())
        if decision.status == "denied":
            # 预算类拒绝不是“下一窗口就好”，留档并推迟，避免静默丢失。
            retry = dict(entry)
            retry["not_before"] = float(now) + HOUR_S
            retry["reason"] = decision.reason
            state.queued.append(retry)
    return out


# ── 7. 真实动作面护栏：空闲 10 分钟释放 / 取消 warm ─────────────────────────


def _sessions_for(source: Any, lease_id: str) -> int:
    if source is None:
        return 0
    if callable(source):
        return int(source(lease_id) or 0)
    if isinstance(source, dict):
        return int(source.get(lease_id) or 0)
    return int(source or 0)


def _contains(source: Any, lease_id: str) -> bool:
    if source is None:
        return False
    if callable(source):
        return bool(source(lease_id))
    if isinstance(source, (set, frozenset, list, tuple)):
        return lease_id in source
    return False


def observe_lease(state: SupplyState, lease: Any, now: float, sessions: Any = 0) -> None:
    """登记租约活动：无会话即记 idle_since；有会话则清空。"""
    lid = str(_get(lease, "id") or "")
    if not lid:
        return
    if _sessions_for(sessions, lid) > 0:
        state.idle_since.pop(lid, None)
    else:
        state.idle_since.setdefault(lid, float(now))


def idle_releases(
    now: float,
    leases: Iterable[Any],
    state: SupplyState,
    *,
    idle_after_s: float = IDLE_RELEASE_S,
    sessions: Any = None,
    in_flight: Any = (),
    uncheckpointed: Any = (),
    roles: tuple[str, ...] = (rot.ROLE_WARM, rot.ROLE_POOL),
) -> list[dict[str, Any]]:
    """空闲 10 分钟释放候选：释放前确认无在途会话/未 checkpoint 工作。"""
    out: list[dict[str, Any]] = []
    for lease in leases:
        lid = str(_get(lease, "id") or "")
        if not lid:
            continue
        if str(_get(lease, "status") or "") != rot.ACTIVE:
            continue
        if str(_get(lease, "role") or "") not in roles:
            continue
        started = state.idle_since.get(lid)
        idle_s = 0.0 if started is None else max(0.0, float(now) - float(started))
        blockers: list[str] = []
        active_sessions = _sessions_for(sessions, lid)
        if active_sessions > 0:
            blockers.append(f"在途会话 {active_sessions}")
        if _contains(in_flight, lid):
            blockers.append("有在途任务")
        if _contains(uncheckpointed, lid):
            blockers.append("有未 checkpoint 工作")
        if started is None:
            blockers.append("未观察到空闲起点")
        elif idle_s < float(idle_after_s):
            blockers.append(f"空闲 {idle_s:.0f}s < {float(idle_after_s):.0f}s")
        out.append(
            {
                "lease_id": lid,
                "account": str(_get(lease, "account") or ""),
                "backend": str(_get(lease, "name") or ""),
                "idle_s": idle_s,
                "release": not blockers,
                "blockers": blockers,
                "reason": "空闲释放" if not blockers else "护栏阻断",
            }
        )
    return out


def warm_cancellations(
    now: float,
    leases: Iterable[Any],
    *,
    reserves: dict[str, Any],
    serviceable: int,
    floor: int,
    reserve_survival: dict[str, float] | None = None,
    sessions: Any = None,
    in_flight: Any = (),
    uncheckpointed: Any = (),
) -> list[dict[str, Any]]:
    """双源**加权**储备覆盖 floor 后，取消 Colab warm（带在途/checkpoint 护栏）。"""
    inv = effective_inventory(
        serviceable=serviceable,
        floor=floor,
        reserves=reserves,
        reserve_survival=reserve_survival,
    )
    deficit = inv.deficit
    if inv.reserve_weighted + 1e-9 < deficit or deficit <= 0:
        return []
    out: list[dict[str, Any]] = []
    for lease in leases:
        if str(_get(lease, "role") or "") != rot.ROLE_WARM:
            continue
        if str(_get(lease, "status") or "") not in (rot.STARTING, rot.ACTIVE):
            continue
        name = str(_get(lease, "name") or "")
        if _provider(name) != lp.PROVIDER_COLAB:
            continue
        lid = str(_get(lease, "id") or "")
        blockers: list[str] = []
        active_sessions = _sessions_for(sessions, lid)
        if active_sessions > 0:
            blockers.append(f"在途会话 {active_sessions}")
        if _contains(in_flight, lid):
            blockers.append("有在途任务")
        if _contains(uncheckpointed, lid):
            blockers.append("有未 checkpoint 工作")
        out.append(
            {
                "lease_id": lid,
                "account": str(_get(lease, "account") or ""),
                "backend": name,
                "cancel": not blockers,
                "blockers": blockers,
                "reason": (
                    f"加权双源储备 {inv.reserve_weighted:.2f} 覆盖 floor {floor}"
                    if not blockers
                    else "储备足够但护栏阻断"
                ),
            }
        )
    return out


# ── 8. 回放对比 ─────────────────────────────────────────────────────────────


_REPLAY_FIELDS: tuple[str, ...] = (
    "ticks",
    "serviceable_ticks",
    "ratio",
    "min_serviceable",
    "max_serviceable",
    "avg_successor_latency_s",
    "p95_successor_latency_s",
    "creates",
    "deaths_seen",
)


def replay_compare(
    baseline: Any,
    candidate: Any,
    *,
    target: int | None = None,
) -> dict[str, Any]:
    """对比两轮回放（``rotation_replay.ReplayResult`` 或其 ``dict``）。

    verdict 口径：先看 ``ratio``（serviceable>=target 占比，越高越好），
    平手再看 ``p95_successor_latency_s``（越低越好）。
    """
    base = {k: _get(baseline, k) for k in _REPLAY_FIELDS}
    cand = {k: _get(candidate, k) for k in _REPLAY_FIELDS}
    delta: dict[str, Any] = {}
    for key in _REPLAY_FIELDS:
        a, b = base.get(key), cand.get(key)
        if a is None or b is None:
            delta[key] = None
        else:
            try:
                delta[key] = float(b) - float(a)
            except (TypeError, ValueError):
                delta[key] = None
    ratio_d = delta.get("ratio")
    p95_d = delta.get("p95_successor_latency_s")
    if ratio_d is not None and abs(ratio_d) > 1e-12:
        verdict = "better" if ratio_d > 0 else "worse"
    elif p95_d is not None and abs(p95_d) > 1e-9:
        verdict = "better" if p95_d < 0 else "worse"
    else:
        verdict = "equal"
    return {
        "target": target,
        "baseline": base,
        "candidate": cand,
        "delta": delta,
        "verdict": verdict,
    }
