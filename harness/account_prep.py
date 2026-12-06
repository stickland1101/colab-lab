#!/usr/bin/env python3
"""ROOTFIX-ACCTPREP：新 Colab 账号暂存 + 休整/入轮转 apply（带 dry-run / rollback）。

背景（L5R4 项 1 预授权提前量，用户 2026-12-02 17:50 点选）
----------------------------------------------------------
若 L5R4 只有项 1（``serviceable>=3`` 占比 <99%）因环境上限 FAIL、其余六项
PASS，用户已预授权按「工程通过口径」运行：休整 ``cozzy1141/1147/1148``
（旧号配额耗尽，runtime 约 300s 即死）+ 新增 2–3 个账号（有效数 8–9）
后复测。

本工具做**提前量暂存**，不是验收动作：

* L5R4 结论落盘前：新账号**不得**进轮转、休整**不得**执行；
* 本工具默认 ``--dry-run``，只读地算出「执行前/执行后」对照；
* 真正执行必须显式 ``--apply --yes``（或 ``--rollback --yes``），由主代理
  在 L5R4 FAIL 结论之后亲手跑；
* 全程不打印任何凭据值；vault 只读条目名。

三个动作
--------
1. **休整**：把 ``cozzy1141/1147/1148`` 在 ``state.json`` 里 ``enabled=false``
   —— 这就是 admin UI「停用」与 ``rotation._eligibility`` 的既有语义：不再
   参与新租约/自动映射，**存量租约继续跑完**（plan 不检查 active 账号的
   enabled），不删 vault 凭据。
2. **入轮转**：对已暂存凭据（vault 里有 ``colab/account/<slug>``）的新账号
   执行 ``StateStore.upsert(enabled=true)``，再走 ``resolve_account_configs``
   分配 ``colab-<字母>`` + 端口（ROOTFIX-PORTFIX 的试绑避让对**新账号同样
   生效**），最后 ``relay_policy.reconcile`` 把策略落盘。
3. **回滚**：``--rollback`` 按 journal 恢复三号的 enabled/冷却/失败计数，
   并把新账号停用（凭据和映射都保留，映射「永不回收」是既有契约）。

暂存（不污染轮转）
------------------
admin UI 的 OAuth 完成会**同时**写 vault 和 ``state.json``（enabled=true），
新号可能在一个 tick 内被轮转选中。要在 L5R4 前只暂存凭据、不进轮转，用：

    python3 harness/account_prep.py --stage-start --slug cozzy1181
    # 浏览器里用**新账号**打开打印出的授权链接 → 同意 →
    # 回跳 localhost:8765 打不开是预期的，复制整条 URL
    python3 harness/account_prep.py --stage-finish --slug cozzy1181 \\
        --redirect-url 'http://localhost:8765/?state=...&code=...'

``--stage-finish`` 只写 ``colab/account/<slug>``（AAD 绑定条目名），**不写**
``state.json``/``rotation.json``，因此轮转看不到它。清单见报告。

常用
----
    python3 harness/account_prep.py --dry-run            # 只读对照（默认）
    python3 harness/account_prep.py --dry-run --json
    python3 harness/account_prep.py --list-stage
    python3 harness/account_prep.py --apply --yes        # L5R4 FAIL 后才跑
    python3 harness/account_prep.py --rollback --yes
    python3 harness/account_prep.py --sample-serviceable --duration 600
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import sys
import time
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
# 与仓库其余脚本一致：裸 import（config/cred/rotation…）依赖这个路径。
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))

import config  # noqa: E402
import cred  # noqa: E402
import relay_policy  # noqa: E402
import rotation as rot  # noqa: E402
import rotation_controller as rc  # noqa: E402
import scheduler as sch  # noqa: E402

#: 要休整的旧账号（配额耗尽，runtime 约 300s 即死）。
REST_SLUGS: tuple[str, ...] = ("cozzy1141", "cozzy1147", "cozzy1148")
#: 预留的新账号 slug（现有编号至 cozzy1180）。
RESERVED_SLUGS: tuple[str, ...] = ("cozzy1181", "cozzy1182", "cozzy1183")
#: 至少要有几个新账号才算「入轮转」目标（有效数 8–9：存量 6 + 新增 2–3）。
MIN_NEW_ACCOUNTS = 2
#: 有效数目标下限/上限（L5R4 预授权口径）。
TARGET_EFFECTIVE_MIN = 8
TARGET_EFFECTIVE_MAX = 9
#: rotation.json 里手写起点（与 UI/后端的 slug 校验一致）。
SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
JOURNAL_VERSION = 1
STAGE_VERSION = 1


# ── 路径 ────────────────────────────────────────────────────────────────────


@dataclass
class Paths:
    """所有可覆盖路径：测试用临时目录，生产用默认（config/state）。"""

    config_dir: Path
    state_dir: Path
    state_file: Path
    vault: Path
    key_file: Path
    rotation_config: Path
    account_map: Path
    rotation_state: Path
    relay_status: Path
    policy_dir: Path
    keepalive: Path
    journal: Path
    stage_state: Path

    def as_dict(self) -> dict[str, str]:
        return {key: str(value) for key, value in vars(self).items()}


def default_paths() -> Paths:
    cfg_dir = config.config_dir()
    state_dir = config.state_dir()
    return Paths(
        config_dir=cfg_dir,
        state_dir=state_dir,
        state_file=cfg_dir / "state.json",
        vault=cfg_dir / "vault.json",
        key_file=cfg_dir / "master.key",
        rotation_config=cfg_dir / "rotation.json",
        account_map=state_dir / "account-backends.json",
        rotation_state=state_dir / "rotation.json",
        relay_status=state_dir / "relay-status.json",
        policy_dir=rc.default_relay_policy_dir(),
        keepalive=HERE / "colab-proxy-keepalive.sh",
        journal=state_dir / "acctprep-journal.json",
        stage_state=state_dir / "acctprep-oauth-stage.json",
    )


def resolve_paths(args: argparse.Namespace) -> Paths:
    paths = default_paths()
    if args.config_dir:
        base = Path(args.config_dir).expanduser()
        paths.config_dir = base
        paths.state_file = base / "state.json"
        paths.vault = base / "vault.json"
        paths.key_file = base / "master.key"
        paths.rotation_config = base / "rotation.json"
    if args.state_dir:
        state = Path(args.state_dir).expanduser()
        paths.state_dir = state
        paths.account_map = state / "account-backends.json"
        paths.rotation_state = state / "rotation.json"
        paths.relay_status = state / "relay-status.json"
        paths.journal = state / "acctprep-journal.json"
        paths.stage_state = state / "acctprep-oauth-stage.json"
    overrides = {
        "state_file": args.state_file,
        "vault": args.vault,
        "key_file": args.key_file,
        "rotation_config": args.rotation_config,
        "account_map": args.account_map,
        "rotation_state": args.rotation_state,
        "relay_status": args.relay_status,
        "policy_dir": args.policy_dir,
        "keepalive": args.keepalive,
        "journal": args.journal,
    }
    for name, value in overrides.items():
        if value:
            setattr(paths, name, Path(value).expanduser())
    return paths


# ── 只读读取 ────────────────────────────────────────────────────────────────


def read_json(path: Path) -> Any:
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def vault_names(paths: Paths) -> tuple[set[str], str]:
    """只取条目名，绝不解密。返回 (names, error)。"""
    if not Path(paths.vault).exists():
        return set(), f"vault 不存在：{paths.vault}"
    try:
        names = set(cred.Vault(paths.vault, paths.key_file).names())
    except Exception as exc:  # noqa: BLE001 — 读不到就当作「未知」，不猜
        return set(), f"vault 读取失败（{type(exc).__name__}: {str(exc)[:160]}）"
    return names, ""


def load_accounts(paths: Paths) -> list[sch.Account]:
    if not Path(paths.state_file).exists():
        return []
    try:
        return sch.StateStore(paths.state_file).accounts()
    except Exception:  # noqa: BLE001 — 坏 state 由调度器自己隔离，这里只读
        return []


def load_journal(paths: Paths) -> dict[str, Any]:
    doc = read_json(paths.journal)
    if not isinstance(doc, dict) or doc.get("version") != JOURNAL_VERSION:
        return {}
    return doc


def manual_slugs(paths: Paths) -> set[str]:
    """手写映射的账号：内置表 + rotation.json 的 accounts 段。"""
    slugs = set(rc.DEFAULT_BACKENDS)
    doc = read_json(paths.rotation_config)
    accounts = doc.get("accounts") if isinstance(doc, dict) else None
    if isinstance(accounts, dict):
        slugs.update(slug for slug in accounts if isinstance(slug, str) and slug)
    return slugs


def lifetime_hint(paths: Paths) -> tuple[float, str]:
    """优先用控制器状态文件里的滚动寿命估计，缺失时回退 L2FIX3 口径。"""
    doc = read_json(paths.rotation_state)
    alloc = doc.get("budget_allocation") if isinstance(doc, dict) else None
    if isinstance(alloc, dict):
        value = alloc.get("mean_lifetime_s")
        source = alloc.get("lifetime_source")
        if isinstance(value, (int, float)) and not isinstance(value, bool) and float(value) > 0:
            return float(value), str(source or "state")
    return float(rot.FALLBACK_MEAN_LIFETIME_S), "fallback"


# ── 端口避让 ────────────────────────────────────────────────────────────────


def make_port_probe(existing_ports: Iterable[int]) -> Any:
    """分配探测：新候选端口真试绑；**已属我们自己的**端口不算冲突。

    生产上 relay 正在监听既有映射端口，单纯 ``probe_port_bindable`` 会把
    它们全判成「被占」并改派（这是 PORTFIX 对账该做的事，不是暂存脚本该做
    的事）。因此既有分配直接视为可用，只有从未分配过的候选端口才试绑。
    既有映射的真实冲突由控制器按 relay-status 对账（``port_reconcile``）。
    """
    ours = {int(port) for port in existing_ports}

    def probe(port: int) -> bool:
        if int(port) in ours:
            return True
        return rc.probe_port_bindable(int(port))

    return probe


# ── 账号/预算视图 ───────────────────────────────────────────────────────────


@dataclass
class Row:
    slug: str
    action: str = "不变"
    backend: str = ""
    port: int = 0
    source: str = ""
    enabled_before: bool = False
    enabled_after: bool = False
    hours_24h: float = 0.0
    hours_7d: float = 0.0
    starts_before: Any = 0
    starts_after: Any = 0
    starts_explicit: bool = False

    def as_dict(self) -> dict[str, Any]:
        return dict(vars(self))


@dataclass
class Plan:
    now: float
    paths: Paths
    rows: list[Row] = field(default_factory=list)
    rest_targets: list[str] = field(default_factory=list)
    ready_new: list[str] = field(default_factory=list)
    pending_new: list[str] = field(default_factory=list)
    conflicts: list[str] = field(default_factory=list)
    adopted: list[str] = field(default_factory=list)
    mapping_before: dict[str, Any] = field(default_factory=dict)
    mapping_after: dict[str, Any] = field(default_factory=dict)
    mapping_changed: bool = False
    relay_plan: dict[str, Any] = field(default_factory=dict)
    proxy_gaps: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    budget_before: dict[str, Any] = field(default_factory=dict)
    budget_after: dict[str, Any] = field(default_factory=dict)
    planned_changes: list[dict[str, Any]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors


def _alloc_starts(n: int, mean_s: float, cfg: rot.RotationConfig) -> dict[str, Any]:
    floor = rot.starts_budget_floor(n, int(getattr(cfg.pool, "min_serving", 0) or 0))
    per = rot.derive_starts_budget(
        max(1, n),
        floor,
        mean_s,
        safety_factor=float(cfg.budget_safety_factor or rot.DEFAULT_BUDGET_SAFETY_FACTOR),
    )
    return {
        "accounts": n,
        "floor": floor,
        "mean_lifetime_s": mean_s,
        "starts_per_account": per if n > 0 else 0,
        "total_starts_24h": per * max(0, n),
    }


def _proxy_upstreams(text: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for match in re.finditer(r"--upstream\s+([A-Za-z0-9_.-]+)=\S+?:(\d+)", text):
        out[match.group(1)] = int(match.group(2))
    return out


def _live_proxy_upstreams() -> dict[str, int] | None:
    """扫描 /proc 找正在跑的 colab_proxy（只读命令行，不碰网络）。"""
    found: dict[str, int] | None = None
    try:
        proc = Path("/proc")
        for entry in proc.iterdir():
            if not entry.name.isdigit():
                continue
            try:
                raw = (entry / "cmdline").read_bytes()
            except OSError:
                continue
            if b"colab_proxy.py" not in raw:
                continue
            text = raw.replace(b"\x00", b" ").decode("utf-8", "replace")
            found = _proxy_upstreams(text)
            break
    except OSError:
        return None
    return found


def _proxy_gaps(paths: Paths, enabled_backends: dict[str, int]) -> list[str]:
    gaps: list[str] = []
    try:
        file_ups = _proxy_upstreams(Path(paths.keepalive).read_text())
    except OSError:
        return [f"读不到代理 keepalive（{paths.keepalive}），无法核对 --upstream 覆盖"]
    live = _live_proxy_upstreams()
    for backend, port in sorted(enabled_backends.items()):
        if file_ups.get(backend) != port:
            gaps.append(f"{backend} 未出现在 keepalive 的 --upstream（应为 {port}）")
        if live is not None and live.get(backend) != port:
            gaps.append(f"{backend} 未出现在正在运行的代理 --upstream（应为 {port}）")
    if live is None:
        gaps.append("未发现正在运行的 colab_proxy：启动/重启时请带上表中全部 --upstream")
    return gaps


def build_plan(paths: Paths, *, now: float | None = None, adopt: Iterable[str] = ()) -> Plan:
    """只读地算出计划；任何路径都只读（dry-run / apply 共用同一套判定）。

    ``adopt``：admin UI「添加账号」直接写进 state.json 并 enabled 的预留号，
    由操作者显式声明「这个号是我刚加的」。只有显式 adopt 才允许接管，避免
    误把别人占用的编号当成自己的；rollback 时按「新增」处理（停用）。
    """
    now = time.time() if now is None else float(now)
    plan = Plan(now=now, paths=paths)
    adopt_set = {str(slug).strip() for slug in adopt if str(slug).strip()}
    for slug in adopt_set:
        if slug not in RESERVED_SLUGS:
            plan.warnings.append(f"--adopt {slug} 不在预留清单 {RESERVED_SLUGS} 里")
        plan.adopted.append(slug)
    names, vault_err = vault_names(paths)
    if vault_err:
        plan.warnings.append(vault_err)
    accounts = load_accounts(paths)
    by_slug = {acc.slug: acc for acc in accounts}
    journal = load_journal(paths)
    journal_prior = journal.get("prior") if isinstance(journal.get("prior"), dict) else {}

    cfg, configs, cfg_warnings = rc.load_rotation_config(
        paths.rotation_config, mapping_path=paths.account_map
    )
    plan.warnings.extend(cfg_warnings)
    mapping = rc.load_account_mapping(paths.account_map)
    plan.mapping_before = json.loads(json.dumps(mapping))
    manual = manual_slugs(paths)

    # —— 休整目标（只对存在且当前 enabled 的账号写；幂等）——
    for slug in REST_SLUGS:
        acc = by_slug.get(slug)
        if acc is None:
            plan.warnings.append(f"state.json 里没有 {slug}（已删除？），休整跳过")
        elif acc.enabled:
            plan.rest_targets.append(slug)

    # —— 预留 slug：暂存状态 / 冲突 ——
    for slug in RESERVED_SLUGS:
        staged = f"colab/account/{slug}" in names
        owner = by_slug.get(slug)
        if (
            owner is not None
            and owner.enabled
            and slug not in journal_prior
            and slug not in adopt_set
        ):
            plan.conflicts.append(slug)
            plan.errors.append(
                f"预留 slug {slug} 已存在于 state.json 且 enabled（不是本工具写入的），"
                "先确认编号是否被占；如果这是你自己用 admin UI 加的，加 --adopt "
                f"{slug} 显式接管"
            )
            continue
        if staged:
            plan.ready_new.append(slug)
        elif slug in adopt_set:
            plan.errors.append(f"--adopt {slug} 没有 vault 凭据 colab/account/{slug}")
        else:
            plan.pending_new.append(slug)
    if len(plan.ready_new) < MIN_NEW_ACCOUNTS:
        plan.warnings.append(
            f"已暂存凭据的新账号只有 {len(plan.ready_new)} 个（目标 2–3）；"
            "apply 至少需要 2 个，否则休整后有效数会掉到目标以下"
        )

    # —— 端口探测：既有分配视为「我们的」，新候选真试绑 ——
    existing_ports: set[int] = {int(ac.port) for ac in configs.values()}
    existing_ports.add(rc.GENERIC_PORT)
    for entry in mapping.get("accounts", {}).values():
        if isinstance(entry, dict) and isinstance(entry.get("port"), int):
            existing_ports.add(int(entry["port"]))
    for entry in mapping.get("migrations", {}).values():
        if isinstance(entry, dict) and isinstance(entry.get("to_port"), int):
            existing_ports.add(int(entry["to_port"]))
    probe = make_port_probe(existing_ports)

    before_enabled = {acc.slug for acc in accounts if acc.enabled}
    after_enabled = (before_enabled - set(plan.rest_targets)) | set(plan.ready_new)
    after_enabled_sorted = sorted(after_enabled)

    new_configs, new_mapping, changed = rc.resolve_account_configs(
        after_enabled_sorted,
        configs,
        mapping,
        now,
        reserved_ports=cfg.reserved_ports,
        port_probe=probe,
    )
    plan.mapping_after = new_mapping
    plan.mapping_changed = bool(changed)

    # 端口唯一性（新分配之间、以及和既有分配之间）
    seen: dict[int, str] = {}
    for slug, ac in new_configs.items():
        other = seen.get(int(ac.port))
        if other is not None and other != slug:
            plan.errors.append(f"端口 {ac.port} 同时分给 {other} 和 {slug}")
        seen[int(ac.port)] = slug
        backend_owner = {
            other_slug: other_ac.backend
            for other_slug, other_ac in new_configs.items()
            if other_slug != slug and other_ac.backend == ac.backend
        }
        if backend_owner:
            plan.errors.append(f"backend {ac.backend} 被多个账号共用：{slug} + {backend_owner}")

    # —— 预算投影（N 变化后的 starts 推导）——
    mean_s, lifetime_source = lifetime_hint(paths)
    mapped_before = {s for s in before_enabled if s in configs}
    mapped_after = {s for s in after_enabled if s in new_configs}
    plan.budget_before = _alloc_starts(len(mapped_before), mean_s, cfg)
    plan.budget_before["lifetime_source"] = lifetime_source
    plan.budget_after = _alloc_starts(len(mapped_after), mean_s, cfg)
    plan.budget_after["lifetime_source"] = lifetime_source

    # —— 对照表 ——
    all_slugs = sorted(set(new_configs) | set(plan.rest_targets))
    for slug in all_slugs:
        ac = new_configs.get(slug) or configs.get(slug)
        entry = (new_mapping.get("accounts") or {}).get(slug)
        source = (
            "manual"
            if slug in manual
            else str((entry or {}).get("source") or ("auto" if entry else "unmapped"))
        )
        explicit = bool(ac and ac.budget_starts_explicit)
        starts_before = (
            int(ac.budget.max_starts_24h)
            if explicit and ac
            else int(plan.budget_before["starts_per_account"])
        )
        starts_after = (
            int(ac.budget.max_starts_24h)
            if explicit and ac
            else int(plan.budget_after["starts_per_account"])
        )
        action = "不变"
        if slug in plan.rest_targets:
            action = "休整（停用）"
        elif slug in plan.ready_new:
            action = "入轮转" if slug not in before_enabled else "已启用（不变）"
        row = Row(
            slug=slug,
            action=action,
            backend=ac.backend if ac else "",
            port=int(ac.port) if ac else 0,
            source=source,
            enabled_before=slug in before_enabled,
            enabled_after=slug in after_enabled,
            hours_24h=float(ac.budget.max_hours_24h) if ac else 0.0,
            hours_7d=float(ac.budget.max_hours_7d) if ac else 0.0,
            starts_before=starts_before,
            starts_after=starts_after,
            starts_explicit=explicit,
        )
        plan.rows.append(row)
        if action == "休整（停用）":
            plan.planned_changes.append({"kind": "disable", "slug": slug})
        elif slug in plan.ready_new and slug not in before_enabled:
            plan.planned_changes.append(
                {"kind": "enable" if slug in by_slug else "create", "slug": slug}
            )
        elif slug in plan.ready_new and slug in adopt_set:
            # admin UI 已经启用过：不改状态，只登记 prior 让 rollback 能停用它。
            plan.planned_changes.append({"kind": "adopt", "slug": slug})

    # —— relay 策略（dry-run 永远只算不写）——
    try:
        plan.relay_plan = relay_policy.reconcile(
            paths.policy_dir,
            relay_policy.DEFAULT_SRC_DIR,
            new_mapping,
            configured=read_json(paths.rotation_config),
            dry_run=True,
        )
    except Exception as exc:  # noqa: BLE001 — 策略算不出来不该拖垮 dry-run
        plan.warnings.append(f"relay 策略预演失败：{type(exc).__name__}: {str(exc)[:160]}")

    # —— 代理 upstream 覆盖（新 backend 不覆盖 = 流量永远到不了）——
    enabled_backends = {
        new_configs[slug].backend: int(new_configs[slug].port) for slug in mapped_after
    }
    plan.proxy_gaps = _proxy_gaps(paths, enabled_backends)

    effective_after = len(mapped_after)
    if plan.ready_new and not (TARGET_EFFECTIVE_MIN <= effective_after <= TARGET_EFFECTIVE_MAX):
        plan.warnings.append(
            f"入轮转后有效账号数 {effective_after} 不在目标 "
            f"{TARGET_EFFECTIVE_MIN}–{TARGET_EFFECTIVE_MAX} 内"
        )
    if len(plan.ready_new) < MIN_NEW_ACCOUNTS and plan.rest_targets:
        plan.errors.append(
            f"只有 {len(plan.ready_new)} 个新账号已暂存（<{MIN_NEW_ACCOUNTS}），"
            "apply 会把 3 个旧号停用却没有足够新号接位"
        )
    return plan


# ── 输出 ────────────────────────────────────────────────────────────────────


def _width(text: str) -> int:
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in str(text))


def render_table(headers: list[str], rows: list[list[Any]]) -> str:
    cells = [[str(c) for c in row] for row in rows]
    widths = [_width(h) for h in headers]
    for row in cells:
        for i, cell in enumerate(row):
            if i < len(widths):
                widths[i] = max(widths[i], _width(cell))

    def fmt(row: list[str]) -> str:
        out = []
        for i, cell in enumerate(row):
            pad = widths[i] - _width(cell)
            out.append(cell + " " * pad)
        return "  ".join(out).rstrip()

    lines = [fmt(headers), "  ".join("-" * w for w in widths)]
    lines.extend(fmt(row) for row in cells)
    return "\n".join(lines)


def _yn(value: bool) -> str:
    return "是" if value else "否"


def print_plan(plan: Plan) -> None:
    p = plan.paths
    print("== ROOTFIX-ACCTPREP 计划（dry-run）==")
    print(f"配置目录   : {p.config_dir}")
    print(f"状态目录   : {p.state_dir}")
    print(f"state.json : {p.state_file}")
    print(f"vault      : {p.vault}（只读条目名）")
    print(f"映射文件   : {p.account_map}")
    print(f"relay 策略 : {p.policy_dir}")
    print()

    print("-- 账号 → backend/端口/预算（执行前 → 执行后）--")
    headers = [
        "slug",
        "动作",
        "backend",
        "端口",
        "来源",
        "启用前",
        "启用后",
        "24h",
        "7d",
        "starts前",
        "starts后",
    ]
    rows = [
        [
            r.slug,
            r.action,
            r.backend,
            r.port,
            r.source,
            _yn(r.enabled_before),
            _yn(r.enabled_after),
            f"{r.hours_24h:.0f}h",
            f"{r.hours_7d:.0f}h",
            f"{r.starts_before}{'*' if r.starts_explicit else ''}",
            f"{r.starts_after}{'*' if r.starts_explicit else ''}",
        ]
        for r in plan.rows
    ]
    print(render_table(headers, rows))
    print("（* = rotation.json 手写的 max_starts_24h，手动优先）")
    print()

    print("-- starts 预算投影（L2FIX4 动态口径）--")
    for label, alloc in (("执行前", plan.budget_before), ("执行后", plan.budget_after)):
        print(
            f"{label}: N={alloc['accounts']} floor={alloc['floor']} "
            f"mean_lifetime={alloc['mean_lifetime_s']:.1f}s"
            f"(source={alloc.get('lifetime_source', '?')}) "
            f"每账号 starts={alloc['starts_per_account']} "
            f"合计/24h={alloc['total_starts_24h']}"
        )
    print()

    print("-- 计划动作 --")
    if plan.rest_targets:
        print(
            f"休整（enabled=false，存量租约自然排空，不删凭据）: " f"{', '.join(plan.rest_targets)}"
        )
    else:
        print("休整：目标账号已全部停用（幂等，无动作）")
    if plan.ready_new:
        print(f"入轮转（凭据已暂存）: {', '.join(plan.ready_new)}")
    else:
        print("入轮转：尚无已暂存凭据的新账号")
    if plan.pending_new:
        print(f"待暂存（vault 里还没有 colab/account/<slug>）: {', '.join(plan.pending_new)}")
    if plan.adopted:
        print(f"显式接管（--adopt，已由 admin UI 启用）: {', '.join(plan.adopted)}")
    if plan.conflicts:
        print(f"冲突（已存在且 enabled，拒绝接管）: {', '.join(plan.conflicts)}")
    print()

    print("-- 映射/relay 策略 --")
    print(f"account-backends.json 变化: {_yn(plan.mapping_changed)}")
    if plan.relay_plan:
        print(
            "relay 策略预演: "
            f"将写 {len(plan.relay_plan.get('written') or [])} 个 / "
            f"新建 {len(plan.relay_plan.get('created') or [])} 个 / "
            f"顺移 {len(plan.relay_plan.get('bumped') or [])} 个 / "
            f"不变 {len(plan.relay_plan.get('unchanged') or [])} 个"
        )
    print()

    print("-- PORTFIX 端口避让 --")
    print(
        "新候选端口在宿主 127.0.0.1 上只 bind 不 listen 试绑；被占/预留/已用即跳下一个。"
        "既有映射端口视为本服务所有（真实冲突交给控制器的 relay-status 对账）。"
    )
    print(
        "预留端口: "
        + (
            ", ".join(
                str(port)
                for port in rc.load_rotation_config(p.rotation_config, mapping_path=p.account_map)[
                    0
                ].reserved_ports
            )
            or "（空）"
        )
    )
    print()

    print("-- 代理 --upstream 覆盖 --")
    if plan.proxy_gaps:
        for gap in plan.proxy_gaps:
            print(f"缺口: {gap}")
        print("处理：给 colab-proxy-keepalive.sh 补 --upstream，然后重启代理进程（只影响新连接）。")
    else:
        print("全部启用 backend 均已被 keepalive/运行中代理覆盖。")
    print()

    print("-- serviceable 采样方法 --")
    print("1) 主口径：每 15s 读 ~/.local/state/colab-lab/rotation.json 的")
    print("   capacity.serviceable / capacity.min_serving / capacity.unreachable；")
    print("   占比 = serviceable>=3 的 tick 数 ÷ 总 tick 数（L5R4 项 1 要求 >=99%）。")
    print("2) 交叉验证：curl -fsS http://127.0.0.1:<端口>/v1/health；拨不通的 backend")
    print("   已被控制器从 serviceable 排除（unreachable），不要按 status 硬数。")
    print("3) 本工具可直接采样：")
    print("   python3 harness/account_prep.py --sample-serviceable --duration 600 --interval 15")
    print()

    if plan.warnings:
        print("-- 警告 --")
        for item in plan.warnings:
            print(f"! {item}")
        print()
    if plan.errors:
        print("-- 阻断 --")
        for item in plan.errors:
            print(f"x {item}")
        print()
    print(
        f"结论: {'可执行（需 --apply --yes）' if plan.ok else '不可执行（先解决阻断项）'}"
        f"；当前仅解析，未写任何文件"
    )


def plan_as_dict(plan: Plan) -> dict[str, Any]:
    return {
        "generated_at": plan.now,
        "paths": plan.paths.as_dict(),
        "rows": [row.as_dict() for row in plan.rows],
        "rest_targets": plan.rest_targets,
        "ready_new": plan.ready_new,
        "pending_new": plan.pending_new,
        "conflicts": plan.conflicts,
        "adopted": plan.adopted,
        "mapping_changed": plan.mapping_changed,
        "relay_plan": plan.relay_plan,
        "proxy_gaps": plan.proxy_gaps,
        "budget_before": plan.budget_before,
        "budget_after": plan.budget_after,
        "warnings": plan.warnings,
        "errors": plan.errors,
        "ok": plan.ok,
        "serviceable_sampling": {
            "source": str(plan.paths.rotation_state),
            "fields": ["capacity.serviceable", "capacity.min_serving", "capacity.unreachable"],
            "interval_s": 15,
            "target_ratio": 0.99,
            "command": (
                "python3 harness/account_prep.py --sample-serviceable "
                "--duration 600 --interval 15"
            ),
        },
    }


# ── apply / rollback ────────────────────────────────────────────────────────


def _snapshot(acc: sch.Account | None) -> dict[str, Any]:
    if acc is None:
        return {"existed": False, "enabled": False}
    return {
        "existed": True,
        "enabled": bool(acc.enabled),
        "cooldown_until": float(acc.cooldown_until or 0.0),
        "consecutive_failures": int(acc.consecutive_failures or 0),
        "last_error": acc.last_error or "",
    }


def _write_journal(paths: Paths, doc: dict[str, Any]) -> None:
    rc._atomic_write_json(paths.journal, doc)


def apply_plan(paths: Paths, plan: Plan, *, yes: bool, reason: str = "") -> int:
    if not yes:
        print("拒绝执行：真执行必须显式 --apply --yes（本刀要求只 dry-run）。")
        return 2
    if not plan.ok:
        print("拒绝执行：计划里有阻断项（见 --dry-run 输出）。")
        return 1
    if not plan.planned_changes:
        print("无需变更：账号状态已是目标（幂等）。")
        return 0

    store = sch.StateStore(paths.state_file)
    journal = load_journal(paths)
    if not journal:
        journal = {
            "version": JOURNAL_VERSION,
            "created_at": plan.now,
            "prior": {},
            "rest": list(REST_SLUGS),
            "new": list(RESERVED_SLUGS),
            "rollbacks": [],
        }
    prior = journal.setdefault("prior", {})
    for change in plan.planned_changes:
        slug = change["slug"]
        if slug not in prior:
            if change["kind"] == "adopt":
                # 显式接管：rollback 的目标是「停用」，不是恢复成启用。
                prior[slug] = {"existed": False, "adopted": True}
            else:
                prior[slug] = _snapshot(store.get(slug))
    journal["applied_at"] = plan.now
    journal["applied_by"] = "account_prep --apply"
    journal["reason"] = reason
    journal["planned"] = plan.planned_changes
    _write_journal(paths, journal)

    changed: list[str] = []
    for change in plan.planned_changes:
        slug = change["slug"]
        if change["kind"] == "adopt":
            changed.append(f"接管 {slug}（保持启用；回滚会停用它）")
            continue
        acc = store.get(slug)
        if change["kind"] == "disable":
            if acc is not None and acc.enabled:
                acc.enabled = False
                store.update(acc)
                changed.append(f"停用 {slug}")
            continue
        if acc is None:
            store.upsert(sch.Account(slug=slug, email=slug, enabled=True))
            changed.append(f"新增并启用 {slug}")
        elif not acc.enabled:
            acc.enabled = True
            store.update(acc)
            changed.append(f"启用 {slug}")

    mapping = plan.mapping_after
    if plan.mapping_changed:
        mapping["updated"] = plan.now
        rc._atomic_write_json(paths.account_map, mapping)
        changed.append("写入 account-backends.json")

    # 即使映射没变也跑一次：策略目录被清空/落后时，新 backend 必须重新落盘。
    try:
        relay_out = relay_policy.reconcile(
            paths.policy_dir,
            relay_policy.DEFAULT_SRC_DIR,
            mapping,
            configured=read_json(paths.rotation_config),
            dry_run=False,
        )
        changed.append(
            f"relay 策略 written={len(relay_out.get('written') or [])} "
            f"created={len(relay_out.get('created') or [])}"
        )
    except Exception as exc:  # noqa: BLE001 — 策略写失败不掩盖账号变更
        print(f"! relay 策略落盘失败：{type(exc).__name__}: {str(exc)[:160]}")
        print("  账号状态已写入；keepalive 的每分钟 relay_policy 会重试。")

    print("== apply 完成 ==")
    for item in changed:
        print(f"* {item}")
    if plan.proxy_gaps:
        print("! 代理 --upstream 仍有缺口，按 dry-run 输出补齐并重启代理（新连接才生效）。")
    print("回滚：python3 harness/account_prep.py --rollback --yes")
    return 0


def rollback(paths: Paths, *, yes: bool) -> int:
    if not yes:
        print("拒绝执行：回滚必须显式 --rollback --yes。")
        return 2
    store = sch.StateStore(paths.state_file)
    journal = load_journal(paths)
    prior = journal.get("prior") if isinstance(journal.get("prior"), dict) else {}
    restored: list[str] = []
    disabled: list[str] = []

    for slug, snap in sorted(prior.items()):
        acc = store.get(slug)
        if acc is None:
            continue
        if snap.get("existed"):
            before = (
                bool(acc.enabled),
                float(acc.cooldown_until or 0.0),
                int(acc.consecutive_failures or 0),
                acc.last_error or "",
            )
            after = (
                bool(snap.get("enabled")),
                float(snap.get("cooldown_until") or 0.0),
                int(snap.get("consecutive_failures") or 0),
                str(snap.get("last_error") or ""),
            )
            if before == after:
                continue
            acc.enabled, acc.cooldown_until, acc.consecutive_failures, acc.last_error = after
            store.update(acc)
            restored.append(f"{slug} → enabled={acc.enabled}")
        elif acc.enabled:
            acc.enabled = False
            store.update(acc)
            disabled.append(slug)

    if not journal:
        # 没有 journal（首次回滚但 apply 记录丢了）：按契约做保守恢复。
        for slug in REST_SLUGS:
            acc = store.get(slug)
            if acc is not None and not acc.enabled:
                acc.enabled = True
                store.update(acc)
                restored.append(f"{slug} → enabled=True（无 journal 的保守恢复）")
        for slug in RESERVED_SLUGS:
            acc = store.get(slug)
            if acc is not None and acc.enabled:
                acc.enabled = False
                store.update(acc)
                disabled.append(slug)
        print("! 没找到 journal：按默认契约恢复（启用三号、停用新号）。")

    if journal:
        journal.setdefault("rollbacks", []).append(
            {"at": time.time(), "restored": restored, "disabled": disabled}
        )
        _write_journal(paths, journal)

    print("== rollback 完成 ==")
    for item in restored:
        print(f"* 恢复 {item}")
    for slug in disabled:
        print(f"* 停用 {slug}（凭据与映射保留，映射永不回收）")
    if not restored and not disabled:
        print("* 无需变更（幂等）")
    print("注：不改 vault 凭据、不改 account-backends.json、不改 rotation.json。")
    return 0


# ── 暂存：只写 vault，不写 state/rotation ───────────────────────────────────


def _stage_doc(paths: Paths) -> dict[str, Any]:
    doc = read_json(paths.stage_state)
    if not isinstance(doc, dict) or doc.get("version") != STAGE_VERSION:
        return {"version": STAGE_VERSION, "states": {}}
    if not isinstance(doc.get("states"), dict):
        doc["states"] = {}
    return doc


def _oauth_modules() -> Any:
    from google_auth_oauthlib.flow import InstalledAppFlow
    from mcp_server_colab_exec.colab_runtime import CLIENT_CONFIG, SCOPES

    return InstalledAppFlow, CLIENT_CONFIG, SCOPES


def stage_start(paths: Paths, slug: str) -> int:
    if not SLUG_RE.match(slug or ""):
        print("slug 只能是小写字母/数字/-/_，且以字母数字开头，最长 32")
        return 2
    if slug not in RESERVED_SLUGS:
        print(f"! {slug} 不在预留清单 {RESERVED_SLUGS} 里（继续，但请确认编号）")
    names, err = vault_names(paths)
    if err:
        print(f"x {err}")
        return 1
    if f"colab/account/{slug}" in names:
        print(f"x vault 里已有 colab/account/{slug}，不覆盖；要重授权先确认旧凭据")
        return 1
    journal = load_journal(paths)
    owner = {acc.slug: acc for acc in load_accounts(paths)}.get(slug)
    if owner is not None and owner.enabled and slug not in (journal.get("prior") or {}):
        print(f"x state.json 里 {slug} 已启用且不是本工具写入的，先确认编号是否被占")
        return 1
    try:
        InstalledAppFlow, client_config, scopes = _oauth_modules()
    except ImportError as exc:
        print(f"x OAuth 依赖缺失：{exc}（生产控制面应已安装 requirements.txt）")
        return 3

    verifier = base64.urlsafe_b64encode(os.urandom(48)).decode().rstrip("=")
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip("=")
    )
    redirect_uri = "http://localhost:8765/"
    flow = InstalledAppFlow.from_client_config(client_config, scopes)
    flow.redirect_uri = redirect_uri
    url, state = flow.authorization_url(
        access_type="offline",
        prompt="consent",
        code_challenge=challenge,
        code_challenge_method="S256",
    )
    doc = _stage_doc(paths)
    doc["states"][state] = {
        "slug": slug,
        "verifier": verifier,
        "redirect_uri": redirect_uri,
        "created": time.time(),
    }
    rc._atomic_write_json(paths.stage_state, doc)
    print("== 暂存授权（第 1/2 步）==")
    print(f"slug: {slug}")
    print("在浏览器里用**新 Google 账号**打开下面这条链接并同意授权：")
    print(url)
    print()
    print("同意后浏览器会跳到 http://localhost:8765/?state=...&code=...（打不开是预期的）。")
    print("复制地址栏整条 URL，回到控制面执行：")
    print(
        f"  python3 harness/account_prep.py --stage-finish --slug {slug} "
        "--redirect-url '<整条 URL>'"
    )
    print("本步只落 PKCE 状态（0600），不写任何账号/轮转配置。")
    return 0


def stage_finish(paths: Paths, slug: str, redirect_url: str) -> int:
    from urllib.parse import parse_qs, urlparse

    if not SLUG_RE.match(slug or ""):
        print("slug 不合法")
        return 2
    qs = parse_qs(urlparse(redirect_url or "").query)
    state = (qs.get("state") or [""])[0]
    if not state:
        print("x 粘回来的 URL 里没有 state= 参数")
        return 2
    doc = _stage_doc(paths)
    info = doc["states"].get(state)
    if not isinstance(info, dict):
        print("x state 不匹配或已使用/过期；重新 --stage-start")
        return 2
    if info.get("slug") != slug:
        print(f"x state 属于 slug={info.get('slug')}，不是 {slug}")
        return 2
    if "code=" not in (redirect_url or ""):
        print("x URL 里没有 code= 参数")
        return 2
    try:
        InstalledAppFlow, client_config, scopes = _oauth_modules()
    except ImportError as exc:
        print(f"x OAuth 依赖缺失：{exc}")
        return 3

    os.environ.setdefault("OAUTHLIB_INSECURE_TRANSPORT", "1")
    flow = InstalledAppFlow.from_client_config(client_config, scopes)
    flow.redirect_uri = info["redirect_uri"]
    flow.fetch_token(authorization_response=redirect_url, code_verifier=info["verifier"])
    payload = json.loads(flow.credentials.to_json())

    try:
        cred.Vault(paths.vault, paths.key_file).put(
            f"colab/account/{slug}",
            payload,
            {
                "account": slug,
                "added": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "source": "acctprep-stage",
            },
        )
    except Exception as exc:  # noqa: BLE001 — 失败不打印 payload
        print(f"x 写入 vault 失败：{type(exc).__name__}: {str(exc)[:160]}")
        return 1

    doc["states"].pop(state, None)
    rc._atomic_write_json(paths.stage_state, doc)

    print("== 暂存授权（第 2/2 步）完成 ==")
    print(f"* vault 已写入 colab/account/{slug}（AAD 绑定条目名，值不回显）")
    print(f"* 拿到 refresh_token: {_yn(bool(payload.get('refresh_token')))}")
    print(f"* 拿到 expiry: {_yn(bool(payload.get('expiry')))}")
    print("* state.json / rotation.json / account-backends.json 均未改动 —— 轮转看不到该账号")
    print("下一步：L5R4 结论 FAIL 且用户预授权口径成立后，再跑 --apply --yes。")
    return 0


def list_stage(paths: Paths) -> int:
    names, err = vault_names(paths)
    if err:
        print(f"! {err}")
    accounts = {acc.slug: acc for acc in load_accounts(paths)}
    journal = load_journal(paths)
    prior = journal.get("prior") if isinstance(journal.get("prior"), dict) else {}
    cfg, configs, _ = rc.load_rotation_config(paths.rotation_config, mapping_path=paths.account_map)
    headers = ["slug", "vault 凭据", "state 条目", "enabled", "backend", "端口", "备注"]
    rows = []
    for slug in RESERVED_SLUGS:
        acc = accounts.get(slug)
        ac = configs.get(slug)
        note = ""
        if slug in prior:
            note = "本工具已 apply 过（可 rollback）"
        elif acc is not None and acc.enabled:
            note = "已启用但非本工具写入 → 冲突，需人工确认"
        rows.append(
            [
                slug,
                _yn(f"colab/account/{slug}" in names),
                _yn(acc is not None),
                _yn(bool(acc and acc.enabled)),
                ac.backend if ac else "-",
                ac.port if ac else "-",
                note,
            ]
        )
    print("== 预留账号暂存状态 ==")
    print(render_table(headers, rows))
    print()
    print("vault=凭据是否已暂存；enabled=是否已进轮转。")
    print("目标：vault=是、enabled=否，直到 L5R4 FAIL 结论后的 --apply。")
    return 0


# ── serviceable 采样 ────────────────────────────────────────────────────────


def sample_serviceable(
    paths: Paths, *, duration_s: float, interval_s: float, threshold: int
) -> int:
    if not Path(paths.rotation_state).exists():
        print(f"x 状态文件不存在：{paths.rotation_state}（控制器没在跑？）")
        return 1
    deadline = time.monotonic() + max(0.0, float(duration_s))
    samples: list[dict[str, Any]] = []
    print(f"采样 {paths.rotation_state}：serviceable>={threshold}，间隔 {interval_s}s")
    while True:
        doc = read_json(paths.rotation_state)
        cap = doc.get("capacity") if isinstance(doc, dict) else None
        cap = cap if isinstance(cap, dict) else {}
        serviceable = int(cap.get("serviceable") or 0)
        sample = {
            "at": time.strftime("%H:%M:%S"),
            "serviceable": serviceable,
            "min_serving": cap.get("min_serving"),
            "accounts": cap.get("accounts"),
            "unreachable": cap.get("unreachable") or [],
            "starts_per_account": cap.get("starts_per_account"),
        }
        samples.append(sample)
        print(
            f"{sample['at']}  serviceable={serviceable} "
            f"min_serving={sample['min_serving']} accounts={sample['accounts']} "
            f"unreachable={sample['unreachable'] or '-'} "
            f"starts/账号={sample['starts_per_account']}"
        )
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(max(0.05, min(float(interval_s), remaining)))
    good = sum(1 for s in samples if s["serviceable"] >= threshold)
    ratio = good / len(samples) if samples else 0.0
    print()
    print(f"样本 {len(samples)}，serviceable>={threshold} 占比 {ratio:.2%}（目标 >=99%）")
    print("口径：每 tick 一条；不可达 backend 已被控制器从 serviceable 排除。")
    return 0


# ── CLI ─────────────────────────────────────────────────────────────────────


def _add_path_args(ap: argparse.ArgumentParser) -> None:
    group = ap.add_argument_group("路径覆盖（测试/演练用）")
    for name in (
        "config-dir",
        "state-dir",
        "state-file",
        "vault",
        "key-file",
        "rotation-config",
        "account-map",
        "rotation-state",
        "relay-status",
        "policy-dir",
        "keepalive",
        "journal",
    ):
        group.add_argument("--" + name, dest=name.replace("-", "_"), default=None)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description=("新账号暂存 + 休整/入轮转 apply（默认 dry-run；真执行需 --apply --yes）"),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "示例:\n"
            "  python3 harness/account_prep.py --dry-run\n"
            "  python3 harness/account_prep.py --apply --yes\n"
            "  python3 harness/account_prep.py --rollback --yes\n"
            "  python3 harness/account_prep.py --stage-start --slug cozzy1181\n"
        ),
    )
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="只读计划（默认）")
    mode.add_argument("--apply", action="store_true", help="执行休整 + 入轮转")
    mode.add_argument("--rollback", action="store_true", help="按 journal 回滚")
    mode.add_argument("--stage-start", action="store_true", help="生成暂存授权链接")
    mode.add_argument(
        "--stage-finish", action="store_true", help="用回跳 URL 写 vault（不写 state）"
    )
    mode.add_argument("--list-stage", action="store_true", help="查看预留账号暂存状态")
    mode.add_argument("--sample-serviceable", action="store_true", help="采样 serviceable 占比")
    ap.add_argument("--slug", default="", help="stage 用账号 slug")
    ap.add_argument("--redirect-url", default="", help="stage-finish 粘回来的整条 URL")
    ap.add_argument("--yes", action="store_true", help="apply/rollback 的显式确认")
    ap.add_argument("--reason", default="", help="记入 journal 的执行原因")
    ap.add_argument(
        "--adopt",
        action="append",
        default=[],
        metavar="SLUG",
        help="显式接管 admin UI 已启用的预留号（可重复）；rollback 会停用它",
    )
    ap.add_argument("--json", action="store_true", help="dry-run 输出 JSON")
    ap.add_argument("--duration", type=float, default=600.0, help="采样时长（秒）")
    ap.add_argument("--interval", type=float, default=15.0, help="采样间隔（秒）")
    ap.add_argument("--threshold", type=int, default=3, help="serviceable 判定阈值")
    _add_path_args(ap)
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    paths = resolve_paths(args)

    if args.stage_start:
        if not args.slug:
            print("--stage-start 需要 --slug")
            return 2
        return stage_start(paths, args.slug.strip())
    if args.stage_finish:
        if not args.slug or not args.redirect_url:
            print("--stage-finish 需要 --slug 和 --redirect-url")
            return 2
        return stage_finish(paths, args.slug.strip(), args.redirect_url.strip())
    if args.list_stage:
        return list_stage(paths)
    if args.sample_serviceable:
        return sample_serviceable(
            paths,
            duration_s=args.duration,
            interval_s=args.interval,
            threshold=args.threshold,
        )
    if args.rollback:
        return rollback(paths, yes=args.yes)

    plan = build_plan(paths, adopt=args.adopt)
    if args.apply:
        print_plan(plan)
        print()
        return apply_plan(paths, plan, yes=args.yes, reason=args.reason)
    if args.json:
        print(json.dumps(plan_as_dict(plan), ensure_ascii=False, indent=2))
    else:
        print_plan(plan)
    return 0 if plan.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
