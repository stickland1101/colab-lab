#!/usr/bin/env python3
"""三口径台数对账（只读）：leases / provider-status / relay agents。

背景（2026-12-21 11:33 现场）::

    bridge.db   colab active=8  kaggle active=1
    relay agents=4  by_pool colab=2 kaggle=2  （dash 尾证，快照 stale 121s）

三个数字来自三种完全不同的东西，直接比较会把“记录数”当成“供给”：

====================  ==========================================  ==================
口径                  含义                                          新鲜度
====================  ==========================================  ==================
``bridge.db leases``  租约**记录**（requested/starting/active/...）   行上有 updated_at/
                                                                  heartbeat_at/expires_at，
                                                                  没有“执行端还活着”这层
                                                                  含义
``provider-status``   控制器按槽位发布的状态（state/health_ok）        ``updated_at`` 心跳；
                                                                  >120s 由读侧标 stale
``relay agents``      真正挂在 relay 上的执行端隧道（``/v1/agents``）  relay 每 5s 刷 relay-status；
                                                                  dash 证据 >120s 判 stale，
                                                                  控制器读 relay-status 用 180s
====================  ==========================================  ==================

本脚本只读，不写任何生产状态、不改配置、不回收租约。它做三件事：

1. 分别解析三类输入，缺失的源显式记 ``no_data``（绝不以 0 冒充）；
2. 按 backend 名对账，列出 ``confirmed`` / ``lease_only`` /
   ``relay_only``；
3. 可选地对 backend 端口做一次只读 ``GET /v1/health``（``--probe-health``），
   用“端口是否真的接到执行端”把 ``lease_only`` 分成
   ``zombie``（503/拒连）与 ``live``（200），从而区分：

   * ``LEASES_STALE``：active 租约里有执行端已死的记录 → 真供给小于记录数；
   * ``RELAY_UNDERCOUNT``：所有 active 租约都健康 → relay 快照少计；
   * ``UNKNOWN``：relay 证据过期且没有端口探活，不能判定谁对。

用法（生产宿主只读）::

    python3 scripts/probe_relay_supply_20261221.py \
        --bridge-db ~/.local/state/bridge/bridge.db \
        --relay-status ~/.local/state/bridge/relay-status.json \
        --provider-status-dir ~/.local/state/colab-lab/provider-status \
        --agents-url http://127.0.0.1:18881/v1/agents \
        --probe-health

    # 离线/回放：用文件代替 URL，--now 固定时钟，--json 输出机器可读结果
    python3 scripts/probe_relay_supply_20261221.py --bridge-db /tmp/x/bridge.db \
        --relay-status /tmp/x/relay-status.json --relay-agents /tmp/x/agents.json \
        --provider-status-dir /tmp/x/provider-status --now 1000000181 --json

退出码：0 = 至少读到一个源（结论可以是 UNKNOWN）；2 = 一个源都读不到/参数错。
"""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from pathlib import Path
from typing import Any

#: 与 harness/provider_status.STALE_S 同口径（读侧标 stale 的阈值）。
PROVIDER_STATUS_STALE_S = 120.0
#: 与 harness/rotation_controller.RELAY_STATUS_MAX_AGE_S 同口径。
RELAY_STATUS_MAX_AGE_S = 180.0
#: dash 尾证判 stale 的阈值（现场 121s 即被判 stale）。
DASH_EVIDENCE_STALE_S = 120.0
#: 单个 JSON 输入的上限：状态文件是小的，超限按 no_data 处理而不是整读。
MAX_JSON_BYTES = 16 * 1024 * 1024
#: bridge.db 里逐行证据的上限，避免大库整读。
MAX_LEASE_ROWS = 5000


def _ts_seconds(value: Any) -> float | None:
    """秒或毫秒时间戳 → 秒；0/负数/非数字 → None。"""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    if out <= 0:
        return None
    if out > 1e11:  # bridge.db 用 UnixMilli；状态文件用 Unix 秒
        out /= 1000.0
    return out


def _int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return int(value)


def _no_data(reason: str, **fields: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"status": "no_data", "reason": reason}
    out.update(fields)
    return out


def _pool_of(name: str) -> str:
    """backend/agent 名 → 池名；不认识的前缀归 ``other``（不猜）。"""
    text = str(name or "").strip().lower()
    for pool in ("colab", "kaggle", "modelscope", "device", "local"):
        if text == pool or text.startswith(pool + "-"):
            return pool
    return "other"


def _read_json_file(path: str | Path) -> dict[str, Any] | list[Any] | None:
    p = Path(path).expanduser()
    try:
        if not p.is_file():
            return None
        if p.stat().st_size > MAX_JSON_BYTES:
            return None
        with open(p, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def _get_json_url(url: str, timeout: float) -> Any:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - 只读本机/内网
            raw = resp.read(MAX_JSON_BYTES + 1)
        if len(raw) > MAX_JSON_BYTES:
            return None
        return json.loads(raw.decode("utf-8", "replace"))
    except (OSError, ValueError, urllib.error.URLError):
        return None


# ── 1. bridge.db leases ─────────────────────────────────────────────────────


def read_bridge_db(path: str | None, *, now: float, max_rows: int = MAX_LEASE_ROWS) -> dict[str, Any]:
    """只读 bridge.db 的 leases 表：聚合计数 + 非终态逐行证据。"""
    if not path:
        return _no_data("not_configured")
    p = Path(path).expanduser()
    if not p.is_file():
        return _no_data("missing", path=str(p))
    uri = "file:" + urllib.parse.quote(str(p)) + "?mode=ro"
    try:
        con = sqlite3.connect(uri, uri=True, timeout=5.0)
    except sqlite3.Error as exc:
        return _no_data(f"open_failed:{type(exc).__name__}", path=str(p))
    try:
        con.row_factory = sqlite3.Row
        tables = {
            row[0]
            for row in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if "leases" not in tables:
            return _no_data("leases_table_missing", path=str(p))
        counts: Counter[tuple[str, str, str]] = Counter()
        for row in con.execute(
            "SELECT kind,state,role,COUNT(*) AS n FROM leases GROUP BY kind,state,role"
        ):
            counts[(str(row["kind"]), str(row["state"]), str(row["role"]))] += int(row["n"])
        by_kind_state: dict[str, dict[str, int]] = {}
        for (kind, state, _role), n in counts.items():
            by_kind_state.setdefault(kind, {})[state] = by_kind_state.setdefault(
                kind, {}
            ).get(state, 0) + n
        rows: list[dict[str, Any]] = []
        for row in con.execute(
            """
            SELECT lease_id,kind,backend,account,instance_id,role,state,
                   expires_at,heartbeat_at,updated_at,active_at
              FROM leases
             WHERE state IN ('requested','starting','active','draining')
             ORDER BY updated_at DESC, lease_id ASC
             LIMIT ?
            """,
            (int(max_rows),),
        ):
            updated = _ts_seconds(row["updated_at"])
            heartbeat = _ts_seconds(row["heartbeat_at"])
            active_at = _ts_seconds(row["active_at"])
            last_seen = max([x for x in (updated, heartbeat, active_at) if x], default=None)
            expires = _ts_seconds(row["expires_at"])
            rows.append(
                {
                    "lease_id": str(row["lease_id"]),
                    "kind": str(row["kind"]),
                    "backend": str(row["backend"]),
                    "account": str(row["account"]),
                    "instance_id": str(row["instance_id"]),
                    "role": str(row["role"]),
                    "state": str(row["state"]),
                    "expires_at": expires,
                    "expired": bool(expires is not None and expires <= now),
                    "last_seen_at": last_seen,
                    "age_s": None if last_seen is None else round(now - last_seen, 1),
                }
            )
        active_by_kind = Counter(
            r["kind"] for r in rows if r["state"] == "active"
        )
        return {
            "status": "ok",
            "path": str(p),
            "active_by_kind": dict(sorted(active_by_kind.items())),
            "by_kind_state": by_kind_state,
            "rows_total": sum(counts.values()),
            "rows_returned": len(rows),
            "rows_truncated": len(rows) >= int(max_rows),
            "rows": rows,
        }
    except sqlite3.Error as exc:
        return _no_data(f"query_failed:{type(exc).__name__}", path=str(p))
    finally:
        con.close()


# ── 2. provider-status/<provider>.json ─────────────────────────────────────


def read_provider_status(
    directory: str | None, *, now: float, stale_s: float = PROVIDER_STATUS_STALE_S
) -> dict[str, Any]:
    """读 provider-status 目录：逐 provider 的新鲜度与逐槽位状态。"""
    if not directory:
        return _no_data("not_configured")
    base = Path(directory).expanduser()
    if not base.is_dir():
        return _no_data("missing", path=str(base))
    providers: list[dict[str, Any]] = []
    for path in sorted(base.glob("*.json")):
        if path.name.startswith("."):
            continue
        doc = _read_json_file(path)
        if not isinstance(doc, dict):
            providers.append(
                {"provider": path.stem, "status": "no_data", "reason": "unreadable"}
            )
            continue
        updated = _ts_seconds(doc.get("updated_at"))
        age = None if updated is None else round(now - updated, 1)
        stale = age is None or age > stale_s
        backends = doc.get("backends") if isinstance(doc.get("backends"), list) else []
        state_counts: Counter[str] = Counter()
        health_counts: Counter[str] = Counter()
        rows: list[dict[str, Any]] = []
        for backend in backends:
            if not isinstance(backend, dict):
                continue
            state = str(backend.get("state") or "unknown")
            health = backend.get("health_ok")
            state_counts[state] += 1
            health_counts["true" if health is True else "false" if health is False else "null"] += 1
            lease = backend.get("lease") if isinstance(backend.get("lease"), dict) else {}
            rows.append(
                {
                    "name": str(backend.get("name") or ""),
                    "instance_id": str(backend.get("instance_id") or ""),
                    "state": state,
                    "health_ok": health if isinstance(health, bool) else None,
                    "role": str(lease.get("role") or ""),
                }
            )
        providers.append(
            {
                "provider": str(doc.get("provider") or path.stem),
                "kind": str(doc.get("kind") or ""),
                "status": "ok",
                "path": str(path),
                "updated_at": updated,
                "age_s": age,
                "stale": stale,
                "stale_threshold_s": stale_s,
                "state_counts": dict(sorted(state_counts.items())),
                "health_counts": dict(sorted(health_counts.items())),
                "backends": rows,
            }
        )
    if not providers:
        return _no_data("no_status_docs", path=str(base))
    return {"status": "ok", "path": str(base), "providers": providers}


# ── 3. relay-status / /v1/agents ────────────────────────────────────────────


def _agent_names(doc: Any) -> list[str] | None:
    """从 /v1/agents 或 relay-status 的 agents 字段取名字；拿不到返回 None。"""
    raw: Any = None
    if isinstance(doc, dict):
        raw = doc.get("agents")
    elif isinstance(doc, list):
        raw = doc
    if not isinstance(raw, list):
        return None
    names: list[str] = []
    for item in raw:
        if isinstance(item, str):
            names.append(item)
        elif isinstance(item, dict):
            name = item.get("name") or item.get("backend") or item.get("agent")
            if isinstance(name, str) and name:
                names.append(name)
    return names


def read_relay_status(
    path: str | None, *, now: float, max_age_s: float = RELAY_STATUS_MAX_AGE_S
) -> dict[str, Any]:
    """读 relay-status.json：更新时间、backend 监听态、group agents 总数/名单。"""
    if not path:
        return _no_data("not_configured")
    doc = _read_json_file(path)
    if not isinstance(doc, dict):
        return _no_data("missing_or_unreadable", path=str(path))
    updated = _ts_seconds(doc.get("updated"))
    age = None if updated is None else round(now - updated, 1)
    groups = doc.get("groups") if isinstance(doc.get("groups"), list) else []
    agents_total = 0
    agents_known_total = False
    names: list[str] = []
    names_available = False
    backend_states: dict[str, dict[str, Any]] = {}
    for group in groups:
        if not isinstance(group, dict):
            continue
        raw_agents = group.get("agents")
        if isinstance(raw_agents, int) and not isinstance(raw_agents, bool):
            agents_total += raw_agents
            agents_known_total = True
        got_names = _agent_names({"agents": raw_agents} if isinstance(raw_agents, list) else None)
        if got_names is not None:
            names.extend(got_names)
            names_available = True
        raw_states = group.get("backend_states")
        if isinstance(raw_states, list):
            for item in raw_states:
                if not isinstance(item, dict):
                    continue
                name = str(item.get("name") or "")
                if name:
                    backend_states[name] = {
                        "addr": str(item.get("addr") or ""),
                        "listen": bool(item.get("listen")),
                        "error": str(item.get("error") or ""),
                    }
    by_pool = Counter(_pool_of(n) for n in names) if names_available else None
    return {
        "status": "ok",
        "path": str(path),
        "updated_at": updated,
        "age_s": age,
        "fresh": age is not None and age <= max_age_s,
        "fresh_threshold_s": max_age_s,
        "dash_stale_threshold_s": DASH_EVIDENCE_STALE_S,
        "dash_stale": age is None or age > DASH_EVIDENCE_STALE_S,
        "agents_total": agents_total if agents_known_total else None,
        "agents_by_pool": dict(sorted(by_pool.items())) if by_pool is not None else None,
        "backend_states": dict(sorted(backend_states.items())),
    }


def read_relay_agents(
    path: str | None, url: str | None, *, timeout: float
) -> dict[str, Any]:
    """读 /v1/agents 的 JSON（文件优先，其次 URL）：逐 agent 名与 by_pool。"""
    if path:
        doc = _read_json_file(path)
        source = f"file:{path}"
    elif url:
        doc = _get_json_url(url, timeout)
        source = f"url:{url}"
    else:
        return _no_data("not_configured")
    names = _agent_names(doc)
    if names is None:
        return _no_data("agents_field_missing", source=source)
    by_pool = Counter(_pool_of(n) for n in names)
    dead = doc.get("dead") if isinstance(doc, dict) else None
    return {
        "status": "ok",
        "source": source,
        "count": len(names),
        "count_field": _int(doc.get("count")) if isinstance(doc, dict) else None,
        "by_pool": dict(sorted(by_pool.items())),
        "agents": names,
        "dead_count": len(dead) if isinstance(dead, list) else None,
        "enabled": doc.get("enabled") if isinstance(doc, dict) else None,
    }


# ── 4. 逐 backend 对账 + 可选端口探活 ───────────────────────────────────────


def _port_of_addr(addr: Any) -> int | None:
    if not isinstance(addr, str) or ":" not in addr:
        return None
    tail = addr.rsplit(":", 1)[-1].strip()
    return int(tail) if tail.isdigit() and 0 < int(tail) < 65536 else None


def probe_health(port: int, *, timeout: float) -> dict[str, Any]:
    """只读 GET 127.0.0.1:<port>/v1/health；503/拒连都算执行端不在。"""
    url = f"http://127.0.0.1:{int(port)}/v1/health"
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - 只读本机
            raw = resp.read(4096)
            code = int(getattr(resp, "status", 0) or 0)
        body: Any = None
        try:
            body = json.loads(raw.decode("utf-8", "replace"))
        except ValueError:
            body = None
        return {
            "url": url,
            "http": code,
            "ok": code == 200,
            "agents": _int(body.get("agents")) if isinstance(body, dict) else None,
        }
    except urllib.error.HTTPError as exc:
        return {"url": url, "http": int(exc.code), "ok": False, "error": "http"}
    except (OSError, urllib.error.URLError) as exc:
        return {"url": url, "http": 0, "ok": False, "error": type(exc).__name__}


def reconcile(
    leases: dict[str, Any],
    agents: dict[str, Any],
    relay_status: dict[str, Any],
    *,
    probe_ports: bool,
    health_timeout: float,
) -> dict[str, Any]:
    """按 backend 名对账，并在有端口时把 lease_only 分成 zombie/live。"""
    active_rows = [
        row
        for row in leases.get("rows") or []
        if row.get("state") == "active" and row.get("backend")
    ]
    lease_names = sorted({str(row["backend"]) for row in active_rows})
    agent_names = list(agents.get("agents") or []) if agents.get("status") == "ok" else []
    agent_set = set(agent_names)
    agents_known = agents.get("status") == "ok"
    backend_states = relay_status.get("backend_states") or {}
    health: dict[str, dict[str, Any]] = {}
    if probe_ports:
        seen: set[int] = set()
        for name in lease_names:
            port = _port_of_addr((backend_states.get(name) or {}).get("addr"))
            if port is None or port in seen:
                continue
            seen.add(port)
            health[name] = probe_health(port, timeout=health_timeout)
    rows: list[dict[str, Any]] = []
    for name in lease_names:
        lease_rows = [r for r in active_rows if r.get("backend") == name]
        in_relay = name in agent_set if agents_known else None
        h = health.get(name)
        if h is None:
            health_class = "unknown"
        elif h.get("ok"):
            health_class = "live"
        else:
            health_class = "zombie"
        if in_relay is None:
            verdict = "relay_unknown"
        elif in_relay and health_class in ("live", "unknown"):
            verdict = "confirmed"
        elif in_relay:
            verdict = "relay_registered_health_bad"
        elif health_class == "live":
            verdict = "relay_missing_health_ok"
        elif health_class == "zombie":
            verdict = "lease_only_zombie"
        else:
            verdict = "lease_only_unverified"
        rows.append(
            {
                "backend": name,
                "pool": _pool_of(name),
                "lease_active": len(lease_rows),
                "lease_ids": [r.get("lease_id") for r in lease_rows][:10],
                "lease_age_s": min(
                    [r["age_s"] for r in lease_rows if r.get("age_s") is not None],
                    default=None,
                ),
                "relay_agent": in_relay,
                "health": h,
                "health_class": health_class,
                "verdict": verdict,
            }
        )
    relay_only = sorted(agent_set - set(lease_names)) if agents_known else []
    zombie = [r["backend"] for r in rows if r["verdict"] == "lease_only_zombie"]
    live = [r["backend"] for r in rows if r["health_class"] == "live"]
    unverified = [r["backend"] for r in rows if r["verdict"] == "lease_only_unverified"]
    return {
        "active_lease_backends": len(lease_names),
        "relay_agents": len(agent_names) if agents_known else None,
        "relay_agents_by_pool": agents.get("by_pool") if agents_known else None,
        "confirmed": [r["backend"] for r in rows if r["verdict"] == "confirmed"],
        "lease_only_zombie": zombie,
        "lease_only_unverified": unverified,
        "relay_only": relay_only,
        "health_live": live,
        "rows": rows,
    }


def determination(
    leases: dict[str, Any],
    agents: dict[str, Any],
    relay_status: dict[str, Any],
    recon: dict[str, Any],
    *,
    min_colab: int,
) -> dict[str, Any]:
    """把“谁对”落成 LEASES_STALE / RELAY_UNDERCOUNT / UNKNOWN 三态。"""
    if leases.get("status") != "ok":
        return {"verdict": "UNKNOWN", "reason": "leases source missing"}
    if agents.get("status") != "ok":
        return {"verdict": "UNKNOWN", "reason": "relay agents source missing"}
    age = relay_status.get("age_s")
    relay_stale = bool(
        relay_status.get("status") == "ok" and relay_status.get("dash_stale")
    )
    zombie = recon.get("lease_only_zombie") or []
    live = recon.get("health_live") or []
    unverified = recon.get("lease_only_unverified") or []
    if zombie and not unverified:
        # 端口探活是当场证据，不依赖 relay 快照新鲜度；relay 只影响 agent 归属。
        colab_live = sum(1 for n in live if _pool_of(n) == "colab")
        return {
            "verdict": "LEASES_STALE",
            "reason": f"{len(zombie)} active lease backend(s) have no live executor",
            "relay_evidence_age_s": age,
            "relay_evidence_stale": relay_stale,
            "real_supply_lower_bound": len(live),
            "colab_supply_lower_bound": colab_live,
            "colab_p0": colab_live < min_colab,
        }
    if relay_stale:
        return {
            "verdict": "UNKNOWN",
            "reason": f"relay evidence age={age}s > {DASH_EVIDENCE_STALE_S}s; cannot judge",
            "relay_evidence_age_s": age,
        }
    if live and not zombie and not unverified:
        return {
            "verdict": "RELAY_UNDERCOUNT",
            "reason": "every probed active lease backend answered health 200",
        }
    return {
        "verdict": "UNKNOWN",
        "reason": (
            "need per-backend /v1/health (--probe-health) to split lease_only; "
            f"zombie={len(zombie)} live={len(live)} unverified={len(unverified)}"
        ),
    }


# ── CLI ────────────────────────────────────────────────────────────────────


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="三口径台数对账（只读）")
    p.add_argument("--bridge-db", help="bridge.db 路径（只读打开）")
    p.add_argument("--relay-status", help="relay-status.json 路径")
    p.add_argument("--relay-agents", help="/v1/agents 的 JSON 文件")
    p.add_argument("--agents-url", help="/v1/agents URL（与 --relay-agents 二选一，文件优先）")
    p.add_argument("--provider-status-dir", help="provider-status 目录")
    p.add_argument("--now", type=float, help="固定当前时间（秒），用于回放")
    p.add_argument("--probe-health", action="store_true", help="对 backend 端口做只读 /v1/health")
    p.add_argument("--health-timeout", type=float, default=2.0)
    p.add_argument("--timeout", type=float, default=3.0, help="URL 读取超时")
    p.add_argument("--min-colab", type=int, default=4, help="colab 供给下限（P0 判定）")
    p.add_argument("--json", action="store_true", help="输出完整 JSON")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    now = float(args.now) if args.now is not None else time.time()
    leases = read_bridge_db(args.bridge_db, now=now)
    providers = read_provider_status(args.provider_status_dir, now=now)
    relay_status = read_relay_status(args.relay_status, now=now)
    agents = read_relay_agents(args.relay_agents, args.agents_url, timeout=args.timeout)
    recon = reconcile(
        leases,
        agents,
        relay_status,
        probe_ports=bool(args.probe_health),
        health_timeout=float(args.health_timeout),
    )
    verdict = determination(
        leases, agents, relay_status, recon, min_colab=max(0, int(args.min_colab))
    )
    doc = {
        "generated_at": now,
        "sources": {
            "leases": leases,
            "provider_status": providers,
            "relay_status": relay_status,
            "relay_agents": agents,
        },
        "reconcile": recon,
        "determination": verdict,
    }
    if args.json:
        print(json.dumps(doc, ensure_ascii=False, indent=1, sort_keys=True))
    else:
        print(f"now={now:.0f}")
        if leases.get("status") == "ok":
            print(
                "leases bridge.db active_by_kind="
                f"{leases.get('active_by_kind')} rows={leases.get('rows_returned')}"
                f"/{leases.get('rows_total')}"
            )
        else:
            print(f"leases no_data reason={leases.get('reason')}")
        if providers.get("status") == "ok":
            for prov in providers.get("providers") or []:
                if prov.get("status") != "ok":
                    print(f"provider-status {prov.get('provider')} no_data")
                    continue
                print(
                    f"provider-status {prov.get('provider')} age_s={prov.get('age_s')} "
                    f"stale={prov.get('stale')} states={prov.get('state_counts')} "
                    f"health={prov.get('health_counts')}"
                )
        else:
            print(f"provider-status no_data reason={providers.get('reason')}")
        if relay_status.get("status") == "ok":
            print(
                f"relay-status age_s={relay_status.get('age_s')} "
                f"fresh(<={relay_status.get('fresh_threshold_s'):.0f}s)={relay_status.get('fresh')} "
                f"dash_stale(>{relay_status.get('dash_stale_threshold_s'):.0f}s)="
                f"{relay_status.get('dash_stale')} agents_total={relay_status.get('agents_total')} "
                f"by_pool={relay_status.get('agents_by_pool')}"
            )
        else:
            print(f"relay-status no_data reason={relay_status.get('reason')}")
        if agents.get("status") == "ok":
            print(
                f"relay-agents count={agents.get('count')} by_pool={agents.get('by_pool')} "
                f"dead={agents.get('dead_count')} source={agents.get('source')}"
            )
        else:
            print(f"relay-agents no_data reason={agents.get('reason')}")
        print(
            "reconcile "
            f"active_lease_backends={recon.get('active_lease_backends')} "
            f"relay_agents={recon.get('relay_agents')} "
            f"confirmed={len(recon.get('confirmed') or [])} "
            f"lease_only_zombie={len(recon.get('lease_only_zombie') or [])} "
            f"lease_only_unverified={len(recon.get('lease_only_unverified') or [])} "
            f"relay_only={len(recon.get('relay_only') or [])}"
        )
        print(
            f"determination {verdict.get('verdict')} reason={verdict.get('reason')} "
            + " ".join(
                f"{k}={verdict[k]}"
                for k in (
                    "real_supply_lower_bound",
                    "colab_supply_lower_bound",
                    "colab_p0",
                )
                if k in verdict
            )
        )
    any_source = any(
        s.get("status") == "ok" for s in (leases, providers, relay_status, agents)
    )
    return 0 if any_source else 2


if __name__ == "__main__":
    sys.exit(main())
