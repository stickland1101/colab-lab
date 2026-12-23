#!/usr/bin/env python3
"""动态 routing shadow 候选评分：只用实测字段，未知不猜。

为什么需要这个模块：unicom-win 的 canary 结论是“真机派发/转录增长无法在本租约
证明”，而 bridge 侧的 ``internal/sched/dynamic.go`` 已经有一套动态打分的语义。
本模块把那套语义搬到 colab-lab 的只读/纯决策面，用于在**不切流**的前提下：

* 对候选执行端打分并排序：``routing.order`` / ``priority`` 只是权重输入，不是
  白名单，也不是固定顺序；
* 资源只认实测：CPU 核数、``/proc/meminfo`` 的 MemTotal/MemAvailable、cgroup
  内存余量、``/proc/loadavg``、会话槽位；没有实测就标 ``UNKNOWN`` 并小幅降权，
  绝不把未知当 0，也绝不用 ``est_mb`` 之类的估算值当容量帽；
* 稳定性来自 uptime、租约剩余、失败/冷却、spawn 成功率和真实 HTTP health；
* 每次决策写真实 JSONL 行，shadow 结果原子写到“切流出口”文件，但
  ``applied=false``，不碰生产 routing/backends。

用法::

    python3 harness/routing_shadow.py \\
      --candidates candidates.json \\
      --decision-log ~/.local/state/colab-lab/routing-shadow.jsonl \\
      --shadow-out ~/.local/state/colab-lab/routing-cutover-shadow.json

``candidates.json`` 是对象数组；``kind=local``（或 ``local=true``）的候选会实测
本机资源，带 ``url`` 的候选会真的发 HTTP GET 到 ``/v1/health`` 并读取它自报的
字段（缺字段仍是 UNKNOWN）。
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sys
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Iterable
from urllib.parse import urlsplit, urlunsplit

# ── 口径常量 ────────────────────────────────────────────────────────────────

#: 与 bridge 同口径的 UNKNOWN 降权：每项 0.10，最多 3 项。
UNKNOWN_PENALTY = 0.10
UNKNOWN_MAX_PENALTY = 3
MB = 1024 * 1024
#: cgroup 无限制哨兵（1<<60 量级）不当作真实余量。
CGROUP_SENTINEL = 1 << 60
#: health 响应最多读 64KiB，避免整读大文件。
HEALTH_MAX_BYTES = 64 * 1024
#: 决策日志/切流出口文件权限。
OUTPUT_MODE = 0o600
#: 允许的候选来源（其余原样保留但标 UNKNOWN 来源）。
#: instabox 是 Kaggle 模式的 leased provider（只持 cred:// 引用），与其它
#: leased 来源同口径参与租约/冷却/relay 稳定性打分；不在此处伪造真 lane。
LEASED_SOURCES = ("colab", "kaggle", "modelscope", "instabox")


# ── 实测输入 ────────────────────────────────────────────────────────────────


def _read_text(path: str, limit: int = 4096) -> str:
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return fh.read(limit)
    except OSError:
        return ""


def cpu_cores() -> int:
    """可用 CPU 核数：优先 affinity，其次 os.cpu_count()；未知返回 0。"""
    try:
        return len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return os.cpu_count() or 0


def meminfo_mb() -> tuple[int, int]:
    """``/proc/meminfo`` 的 (MemTotal, MemAvailable)，单位 MiB；缺失为 0。"""
    total = avail = 0
    for line in _read_text("/proc/meminfo", 64 * 1024).splitlines():
        key, _, rest = line.partition(":")
        parts = rest.strip().split()
        if not parts:
            continue
        try:
            kib = int(parts[0])
        except ValueError:
            continue
        if key == "MemTotal":
            total = kib // 1024
        elif key == "MemAvailable":
            avail = kib // 1024
    return total, avail


def _cgroup_dir(kind: str) -> Path | None:
    """按 ``/proc/self/cgroup`` 找当前进程的 cgroup 目录（v2 或 v1 memory）。"""
    raw = _read_text("/proc/self/cgroup", 8 * 1024)
    for line in raw.splitlines():
        parts = line.split(":", 2)
        if len(parts) != 3:
            continue
        _, controllers, rel = parts
        rel = rel.strip().lstrip("/")
        if kind == "v2" and controllers == "" and not rel.startswith(".."):
            return Path("/sys/fs/cgroup") / rel
        if kind == "v1" and "memory" in controllers.split(","):
            return Path("/sys/fs/cgroup/memory") / rel
    return None


def cgroup_memory_budget_mb() -> int:
    """cgroup 内存余量 MiB：limit - usage；无限制/未知返回 0（表示无约束）。"""
    candidates: list[tuple[str, str]] = [
        ("memory.max", "memory.current"),
        ("memory.high", "memory.current"),
        ("memory.limit_in_bytes", "memory.usage_in_bytes"),
    ]
    dirs = [_cgroup_dir("v2"), _cgroup_dir("v1")]
    for base in dirs:
        if base is None:
            continue
        for limit_name, usage_name in candidates:
            limit_raw = _read_text(str(base / limit_name), 64).strip()
            if not limit_raw or limit_raw == "max":
                continue
            try:
                limit = int(limit_raw)
                usage = int(_read_text(str(base / usage_name), 64).strip() or "0")
            except ValueError:
                continue
            if limit <= 0 or limit >= CGROUP_SENTINEL:
                return 0
            return max(0, (limit - usage) // MB)
    return 0


def load1() -> float:
    try:
        return float(os.getloadavg()[0])
    except (AttributeError, OSError):
        return -1.0


def uptime_s() -> int:
    raw = _read_text("/proc/uptime", 128).split()
    try:
        return int(float(raw[0]))
    except (IndexError, ValueError):
        return 0


def measure_local() -> dict[str, Any]:
    """一次真实的本机资源快照；每个字段都是读出来的，不是估的。"""
    total, avail = meminfo_mb()
    return {
        "cpu_cores": cpu_cores(),
        "mem_total_mb": total,
        "mem_avail_mb": avail,
        "mem_budget_mb": cgroup_memory_budget_mb(),
        "load1": load1(),
        "uptime_s": uptime_s(),
        "os": platform.system().lower(),
    }


@dataclass
class Health:
    status: str = "not-probed"  # online / http-N / unreachable / bad-json / not-provided
    latency_ms: float = -1.0
    doc: dict[str, Any] = field(default_factory=dict)
    error: str = ""


def _safe_url(url: str) -> str:
    """去掉 URL 里的 userinfo，日志/报告绝不落凭据。"""
    try:
        parts = urlsplit(url)
    except ValueError:
        return "<invalid-url>"
    host = parts.hostname or ""
    if parts.port:
        host = f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def probe_health(url: str | None, timeout: float = 3.0) -> Health:
    """真的发 HTTP GET；只读 JSON 对象。失败是状态，不是异常。"""
    if not url:
        return Health(status="not-provided")
    started = time.monotonic()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - 操作者给定
            code = resp.getcode()
            body = resp.read(HEALTH_MAX_BYTES)
    except urllib.error.HTTPError as exc:
        return Health(status=f"http-{exc.code}", error=type(exc).__name__)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return Health(status="unreachable", error=type(exc).__name__)
    latency = (time.monotonic() - started) * 1000.0
    if code != 200:
        return Health(status=f"http-{code}", latency_ms=latency)
    try:
        doc = json.loads(body)
    except ValueError:
        return Health(status="bad-json", latency_ms=latency)
    if not isinstance(doc, dict):
        return Health(status="bad-json", latency_ms=latency, error="not-object")
    return Health(status="online", latency_ms=latency, doc=doc)


# ── 候选与决策 ──────────────────────────────────────────────────────────────


@dataclass
class Candidate:
    index: int = 0
    name: str = ""
    source: str = "unknown"
    local: bool = False

    # 配置输入：只作权重，不作白名单。
    priority: int = 0
    order_index: int = -1
    wanted: bool = False

    # 资源：实测字段；0/-1 表示未知，不表示 0 资源。
    cpu_cores: int = 0
    mem_total_mb: int = 0
    mem_avail_mb: int = 0
    mem_budget_mb: int = 0
    load1: float = -1.0
    sessions: int = 0
    max_sessions: int = 0
    free_sessions: int = -1
    est_mb: int = 0  # 仅记录，绝不作为容量帽

    # 稳定性。
    uptime_s: int = 0
    lease_remaining_s: int = -1
    draining: bool = False
    failures: int = 0
    cooldown_until: int = 0
    spawn_success: float = -1.0

    # 能力/来源。
    os: str = ""
    env_tier: str = ""
    adapter_fits: bool = False

    # 真实 health 探针。
    health: str = "not-probed"
    health_latency_ms: float = -1.0
    url: str = ""

    extra: dict[str, Any] = field(default_factory=dict)

    def slots_text(self) -> str:
        if self.max_sessions > 0:
            return f"{self.sessions}/{self.max_sessions}"
        return f"{self.sessions}/inf"


@dataclass
class Decision:
    candidate: Candidate
    score: float = 0.0
    resource: float = 0.0
    stability: float = 0.0
    capability: float = 0.0
    priority_w: float = 0.0
    order_w: float = 0.0
    want_w: float = 0.0
    unknown_penalty: float = 0.0
    unknown: list[str] = field(default_factory=list)
    downweight: list[str] = field(default_factory=list)
    why: list[str] = field(default_factory=list)
    rank: int = 0
    selected: bool = False


def _num(
    value: Any,
    *,
    integer: bool = False,
    minimum: float | None = None,
    maximum: float | None = None,
) -> Any:
    """只接受真数字（bool 不算），否则返回 None；不猜、不转换字符串。"""
    if isinstance(value, bool):
        return None
    if integer:
        if isinstance(value, int):
            out: Any = value
        else:
            return None
    else:
        if isinstance(value, (int, float)):
            out = float(value)
        else:
            return None
    if minimum is not None and out < minimum:
        return None
    if maximum is not None and out > maximum:
        return None
    return out


def _merge_health(c: Candidate, health: Health) -> None:
    c.health = health.status
    c.health_latency_ms = health.latency_ms
    if health.status != "online":
        return
    doc = health.doc
    mapping: dict[str, tuple[str, bool, float | None]] = {
        "cpu_cores": ("cpu_cores", True, 0),
        "mem_total_mb": ("mem_total_mb", True, 0),
        "mem_avail_mb": ("mem_avail_mb", True, 0),
        "mem_budget_mb": ("mem_budget_mb", True, 0),
        "load1": ("load1", False, 0),
        "sessions": ("sessions", True, 0),
        "max_sessions": ("max_sessions", True, 0),
        "free_sessions": ("free_sessions", True, 0),
        "uptime_s": ("uptime_s", True, 0),
        "lease_remaining_s": ("lease_remaining_s", True, 0),
        "failures": ("failures", True, 0),
        "cooldown_until": ("cooldown_until", True, 0),
        "spawn_success": ("spawn_success", False, 0),
        "est_mb": ("est_mb", True, 0),
    }
    for key, (attr, integer, minimum) in mapping.items():
        maximum = 1.0 if key == "spawn_success" else None
        value = _num(doc.get(key), integer=integer, minimum=minimum, maximum=maximum)
        if value is not None:
            setattr(c, attr, value)
    if isinstance(doc.get("draining"), bool):
        c.draining = doc["draining"]
    if isinstance(doc.get("adapter_fits"), bool):
        c.adapter_fits = doc["adapter_fits"]
    if isinstance(doc.get("os"), str) and doc["os"].strip():
        c.os = doc["os"].strip().lower()
    if isinstance(doc.get("env_tier"), str) and doc["env_tier"].strip():
        c.env_tier = doc["env_tier"].strip()


def candidate_from_entry(entry: dict[str, Any], index: int, timeout: float = 3.0) -> Candidate:
    """把一行候选配置 + 实测结果合成 Candidate；缺字段保持未知默认值。"""
    name = entry.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"candidate[{index}] 缺 name")
    kind = str(entry.get("kind") or entry.get("source") or "resident").strip().lower()
    local = bool(entry.get("local")) or kind in ("local", "host", "self")
    source = "local" if local else kind
    c = Candidate(index=index, name=name.strip(), source=source, local=local)

    c.priority = int(_num(entry.get("priority"), integer=True) or 0)
    order = _num(entry.get("order_index", entry.get("order")), integer=True)
    c.order_index = int(order) if order is not None else -1
    c.wanted = bool(entry.get("wanted"))
    est = _num(entry.get("est_mb"), integer=True, minimum=0)
    if est is not None:
        c.est_mb = int(est)
    if isinstance(entry.get("adapter_fits"), bool):
        c.adapter_fits = entry["adapter_fits"]
    if isinstance(entry.get("os"), str) and entry["os"].strip():
        c.os = entry["os"].strip().lower()
    if isinstance(entry.get("env_tier"), str) and entry["env_tier"].strip():
        c.env_tier = entry["env_tier"].strip()

    url = entry.get("url")
    if isinstance(url, str) and url.strip():
        c.url = url.strip()
        _merge_health(c, probe_health(c.url, timeout=timeout))

    if local:
        # 本机 /proc/cgroup 是直接实测，优先级高于 relay 自报的同名字段；
        # health 仍可补充 sessions/spawn_success 等本机读不到的稳定性输入。
        metrics = measure_local()
        for key, value in metrics.items():
            setattr(c, key, value)
        if not c.os:
            c.os = str(metrics.get("os") or "")
    return c


def score_candidate(c: Candidate, now: int) -> Decision:
    """对单台执行端打分；不排除任何候选，未知字段标 UNKNOWN 并降权。"""
    d = Decision(candidate=c)

    def unknown(field_name: str) -> None:
        d.unknown.append(field_name)

    def down(reason: str) -> None:
        d.downweight.append(reason)

    def why(fmt: str, *args: Any) -> None:
        d.why.append(fmt % args if args else fmt)

    # 资源：只用实测内存余量；cgroup 有值时与宿主余量取小。
    mem_avail = c.mem_avail_mb
    if c.mem_budget_mb > 0 and (mem_avail <= 0 or c.mem_budget_mb < mem_avail):
        mem_avail = c.mem_budget_mb
        why("mem_budget=%dMB", c.mem_budget_mb)
    if mem_avail > 0:
        d.resource += min(4.0, mem_avail / 1024.0)
        why("mem_measured=%dMB", mem_avail)
    else:
        unknown("mem_avail")
    if c.est_mb > 0:
        # 明确只记录：est_mb 不参与分母、不封顶、不决定准入。
        why("est_mb=%dMB(informational-only)", c.est_mb)

    if c.cpu_cores > 0:
        d.resource += min(3, c.cpu_cores) * 0.25
        why("cpu=%d", c.cpu_cores)
    else:
        unknown("cpu")

    if c.cpu_cores > 0 and c.load1 >= 0:
        d.resource -= min(2.0, c.load1 / c.cpu_cores)
        why("load1=%.2f", c.load1)
    elif c.load1 > 0:
        unknown("load1_no_cpu")
    else:
        unknown("load1")

    if c.max_sessions > 0:
        idle = 1.0 - (c.sessions / c.max_sessions)
        d.resource += 2.0 * idle
        why("sessions=%s", c.slots_text())
    elif c.free_sessions >= 0:
        d.resource += min(2.0, c.free_sessions / 4.0)
        why("free_sessions=%d", c.free_sessions)
    else:
        # 0=不限：没有上限字段不代表满载，也不设固定帽。
        unknown("slots")

    # 稳定性。
    src = c.source
    if c.local:
        d.stability += 1.0
        why("local")
    elif src == "resident":
        d.stability += 2.5
        why("resident")
    elif src in LEASED_SOURCES:
        if c.draining:
            d.stability -= 6
            down("lease_draining")
        if c.lease_remaining_s < 0:
            unknown("lease_remaining")
        elif c.lease_remaining_s < 900:
            d.stability -= 4
            down("lease_near_expiry")
            why("lease_remaining=%ds", c.lease_remaining_s)
        elif c.lease_remaining_s < 3600:
            d.stability -= 1
            down("lease_short")
            why("lease_remaining=%ds", c.lease_remaining_s)
        else:
            d.stability += 0.5
            why("lease_remaining=%ds", c.lease_remaining_s)
    else:
        unknown("source")

    if c.uptime_s > 0:
        d.stability += min(1.5, c.uptime_s / 7200.0)
        why("uptime=%ds", c.uptime_s)
    else:
        unknown("uptime")

    if c.failures > 0:
        d.stability -= min(3.0, float(c.failures))
        down("recent_failures")
        why("failures=%d", c.failures)
    if c.cooldown_until > now:
        d.stability -= 3
        down("cooldown")
        why("cooldown_until=%d", c.cooldown_until)
    if c.spawn_success >= 0:
        d.stability += (c.spawn_success - 0.5) * 2
        why("spawn_success=%.2f", c.spawn_success)
    else:
        unknown("spawn_success")

    if c.health == "online":
        d.stability += 0.2
        why("health=online latency_ms=%.1f", c.health_latency_ms)
    elif c.health.startswith("http-"):
        d.stability -= 1.0
        down("health_" + c.health)
    elif c.health == "unreachable":
        d.stability -= 1.5
        down("health_unreachable")
    elif c.health == "bad-json":
        d.stability -= 0.5
        down("health_bad_json")

    # 能力：路径/OS 硬门在调用方；这里只给未知字段小降权。
    if c.os.strip():
        d.capability += 0.1
        why("os=%s", c.os)
    else:
        unknown("os")
    if not c.adapter_fits:
        d.capability -= 0.2
        down("adapter_path_unverified")

    # 配置只作权重：priority 千分位、order 每档 -0.05、显式 want +0.35。
    d.priority_w = c.priority / 1000.0
    if c.order_index >= 0:
        d.order_w = -0.05 * c.order_index
        why("order_index=%d", c.order_index)
    if c.wanted:
        d.want_w = 0.35
        why("wanted")

    n = min(len(d.unknown), UNKNOWN_MAX_PENALTY)
    d.unknown_penalty = -UNKNOWN_PENALTY * n
    d.score = (
        d.resource
        + d.stability
        + d.capability
        + d.priority_w
        + d.order_w
        + d.want_w
        + d.unknown_penalty
    )
    return d


def rank_candidates(cands: Iterable[Candidate], now: int) -> list[Decision]:
    """全量打分后按 score 降序；同分只按输入下标稳定排序，不按固定序。"""
    decisions = [score_candidate(c, now) for c in cands]
    decisions.sort(key=lambda d: (-d.score, d.candidate.index))
    for i, d in enumerate(decisions, 1):
        d.rank = i
        d.selected = i == 1
    return decisions


# ── 输出：decision log + 切流出口 ───────────────────────────────────────────


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def decision_row(d: Decision, *, ts: float, trace: str, log_path: str) -> dict[str, Any]:
    c = d.candidate
    return {
        "ts": _iso(ts),
        "ts_unix": round(ts, 3),
        "trace": trace,
        "mode": "shadow",
        "event": "route.decision",
        "rank": d.rank,
        "selected": d.selected,
        "candidate": c.name,
        "source": c.source,
        "score": round(d.score, 4),
        "components": {
            "resource": round(d.resource, 4),
            "stability": round(d.stability, 4),
            "capability": round(d.capability, 4),
            "priority": round(d.priority_w, 4),
            "order": round(d.order_w, 4),
            "want": round(d.want_w, 4),
            "unknown_penalty": round(d.unknown_penalty, 4),
        },
        "inputs": {
            "cpu_cores": c.cpu_cores,
            "mem_total_mb": c.mem_total_mb,
            "mem_avail_mb": c.mem_avail_mb,
            "mem_budget_mb": c.mem_budget_mb,
            "load1": c.load1,
            "sessions": c.sessions,
            "max_sessions": c.max_sessions,
            "free_sessions": c.free_sessions,
            "est_mb": c.est_mb,
            "uptime_s": c.uptime_s,
            "lease_remaining_s": c.lease_remaining_s,
            "draining": c.draining,
            "failures": c.failures,
            "cooldown_until": c.cooldown_until,
            "spawn_success": c.spawn_success,
            "os": c.os,
            "env_tier": c.env_tier,
            "adapter_fits": c.adapter_fits,
            "priority": c.priority,
            "order_index": c.order_index,
            "wanted": c.wanted,
        },
        "health": {
            "status": c.health,
            "latency_ms": round(c.health_latency_ms, 3) if c.health_latency_ms >= 0 else -1,
            "url": _safe_url(c.url) if c.url else "",
        },
        "unknown": list(d.unknown),
        "downweight": list(d.downweight),
        "why": list(d.why),
        "decision_log": log_path,
    }


def append_jsonl(path: str | Path, rows: Iterable[dict[str, Any]]) -> int:
    rows = list(rows)
    if not rows:
        return 0
    p = Path(path).expanduser()
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "a", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.chmod(p, OUTPUT_MODE)
    return len(rows)


def write_shadow_cutover(path: str | Path, doc: dict[str, Any]) -> Path:
    """原子写切流出口；先写同目录临时文件再 replace，权限 0600。"""
    p = Path(path).expanduser()
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=p.name + ".", suffix=".tmp", dir=str(p.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.chmod(tmp, OUTPUT_MODE)
        os.replace(tmp, p)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return p


def build_shadow_doc(
    decisions: list[Decision],
    *,
    ts: float,
    trace: str,
    log_path: str,
    cutover_path: str,
    host: dict[str, Any],
) -> dict[str, Any]:
    selected = decisions[0].candidate.name if decisions else None
    return {
        "version": 1,
        "mode": "shadow",
        "applied": False,
        "event": "route.shadow.cutover",
        "generated_at": _iso(ts),
        "generated_unix": round(ts, 3),
        "trace": trace,
        "selected": selected,
        "ranked": [
            {
                "rank": d.rank,
                "candidate": d.candidate.name,
                "source": d.candidate.source,
                "score": round(d.score, 4),
                "selected": d.selected,
                "unknown": list(d.unknown),
                "downweight": list(d.downweight),
            }
            for d in decisions
        ],
        "decision_log": log_path,
        "cutover_exit": cutover_path,
        "host_measured": host,
        "notes": [
            "shadow only: production routing/backends/spec were not written",
            "applied=false; a separate operator-approved cutover is required",
            "est_mb is recorded but never used as a capacity cap",
        ],
    }


def run(
    entries: list[dict[str, Any]],
    *,
    decision_log: str | Path,
    shadow_out: str | Path,
    timeout: float = 3.0,
    trace: str = "",
    now: float | None = None,
) -> tuple[list[Decision], dict[str, Any]]:
    ts = time.time() if now is None else float(now)
    now_i = int(ts)
    trace = trace or os.environ.get("BRIDGE_TRACE_ID", "") or "routing-shadow"
    cands = [candidate_from_entry(e, i, timeout=timeout) for i, e in enumerate(entries)]
    if not cands:
        raise ValueError("至少需要一个候选")
    decisions = rank_candidates(cands, now_i)
    log_path = str(Path(decision_log).expanduser())
    cutover_path = str(Path(shadow_out).expanduser())
    rows = [decision_row(d, ts=ts, trace=trace, log_path=log_path) for d in decisions]
    append_jsonl(log_path, rows)
    doc = build_shadow_doc(
        decisions,
        ts=ts,
        trace=trace,
        log_path=log_path,
        cutover_path=cutover_path,
        host=measure_local(),
    )
    write_shadow_cutover(cutover_path, doc)
    return decisions, doc


# ── CLI ─────────────────────────────────────────────────────────────────────


def _load_candidates(path: str) -> list[dict[str, Any]]:
    if path == "-":
        doc = json.load(sys.stdin)
    else:
        with open(Path(path).expanduser(), encoding="utf-8") as fh:
            doc = json.load(fh)
    if isinstance(doc, dict):
        doc = doc.get("candidates")
    if not isinstance(doc, list):
        raise ValueError("candidates 必须是数组（或 {candidates: [...]}）")
    out = []
    for i, entry in enumerate(doc):
        if not isinstance(entry, dict):
            raise ValueError(f"candidate[{i}] 不是对象")
        out.append(entry)
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="动态 routing shadow 评分（实测优先，不切流）")
    ap.add_argument("--candidates", required=True, help="候选 JSON 文件（- 读 stdin）")
    ap.add_argument(
        "--decision-log",
        default="~/.local/state/colab-lab/routing-shadow.jsonl",
        help="决策日志 JSONL（真实行，追加）",
    )
    ap.add_argument(
        "--shadow-out",
        default="~/.local/state/colab-lab/routing-cutover-shadow.json",
        help="切流出口（shadow，applied=false）",
    )
    ap.add_argument("--timeout-s", type=float, default=3.0, help="health HTTP 超时（默认 3s）")
    ap.add_argument("--trace", default="", help="trace id（默认 BRIDGE_TRACE_ID）")
    ap.add_argument("--now", type=float, default=None, help="固定时间戳（测试/回放用）")
    ap.add_argument("--json", action="store_true", help="stdout 输出决策 JSON 行")
    args = ap.parse_args(argv)

    try:
        entries = _load_candidates(args.candidates)
        decisions, doc = run(
            entries,
            decision_log=args.decision_log,
            shadow_out=args.shadow_out,
            timeout=args.timeout_s,
            trace=args.trace,
            now=args.now,
        )
    except (OSError, ValueError) as exc:
        print(f"ROUTING-SHADOW-ERROR {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2

    if args.json:
        for d in decisions:
            row = decision_row(
                d,
                ts=doc["generated_unix"],
                trace=doc["trace"],
                log_path=doc["decision_log"],
            )
            print(json.dumps(row, ensure_ascii=False, sort_keys=True))
    else:
        for d in decisions:
            c = d.candidate
            print(
                f"ROUTE-SHADOW rank={d.rank} candidate={c.name} source={c.source} "
                f"score={d.score:.3f} selected={str(d.selected).lower()} "
                f"cpu={c.cpu_cores} mem_avail={c.mem_avail_mb}MB load1={c.load1:.2f} "
                f"unknown={','.join(d.unknown) or '-'} "
                f"downweight={','.join(d.downweight) or '-'}"
            )
        print(
            f"ROUTING-SHADOW-DONE selected={doc['selected']} applied=false "
            f"log={doc['decision_log']} out={doc['cutover_exit']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
