#!/usr/bin/env python3
"""Provider 状态发布与发现（冻结契约，admin UI / bridge UI lane 共用口径）。

契约（不得单方修改；与 bridge dash 侧同一口径）：

* Provider 状态 JSON::

      {provider, kind: resident|leased, updated_at,
       backends: [{name, state, health_ok, load, mem_pct,
                   sessions: {active, max},
                   lease: {role, remaining_s, expires_at}|null,
                   balance: {amount, currency, runway_h}|null,
                   region, size, instance_id}],
       events: [{ts, event, backend, detail}]}

  可选扩展字段（向后兼容，bridge 解析时应忽略未知字段）：
  ``backends[].migration_gate``（resident 迁移门布尔值）、
  ``backends[].degraded`` / 顶层 ``stale`` / ``degraded``（聚合时由 admin
  标注，发布方不写）。

* 日志字段：``{ts, level, provider, backend, kind, event, session_id?, msg}``，
  ``event ∈ onboard|register|health|drain|migrate|offboard|error|info``。

发布方（leased 控制器 colab/kaggle/modelscope、resident provisioner）统一经
:func:`publish_status` 或 :class:`ProviderStatusPublisher` 写状态文件：
原子写（临时文件 + ``os.replace``）、``updated_at`` 心跳、事件流随状态同文件
滚动保留。文件落点约定为 ``<provider-status-dir>/<provider>.json``；目录解析
优先级：显式参数 > ``COLAB_LAB_PROVIDER_STATUS_DIR`` > 偏好目录下的
``provider-status/`` > ``config.state_dir()/provider-status``。

读取方（admin pools API）经 :func:`discover_status_docs` 扫描目录，再用
:func:`mark_stale` 标注：``updated_at`` 距今 >120s 判 stale 并标 degraded。

本模块只用标准库，不读写任何凭据。
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from pathlib import Path
from typing import Any, Callable

PROVIDER_KINDS = ("resident", "leased")
LOG_EVENTS = frozenset(
    {"onboard", "register", "health", "drain", "migrate", "offboard", "error", "info"}
)
EVENTS = LOG_EVENTS
STALE_S = 120
MAX_EVENTS = 100
DEFAULT_STATUS_DIRNAME = "provider-status"
ENV_STATUS_DIR = "COLAB_LAB_PROVIDER_STATUS_DIR"

_PROVIDER_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_TERMINAL_STATES = frozenset({"stopped", "lost", "failed", "dead", "offboarded"})
_ACTIVE_STATES = frozenset({"active", "running", "online", "ready", "serving"})


def _number(value: Any, default: float = 0.0) -> float:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return default
    return out


def _int_or_none(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def _float_or_none(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out


def _bool_or_none(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    return None


def valid_provider_name(provider: Any) -> bool:
    return bool(_PROVIDER_RE.match(str(provider or "").strip().lower()))


def default_status_dir(preferred: str | Path | None = None) -> Path:
    """状态目录解析：显式偏好目录 > 环境变量 > config.state_dir()。

    ``preferred`` 一般是控制器已有的状态目录（如 ``account_state_dir()`` 或
    公开租约文件的父目录）；其下加 ``provider-status/`` 子目录，测试用临时
    目录即天然隔离。环境变量优先级高于偏好目录，便于部署统一收口。
    """
    override = os.environ.get(ENV_STATUS_DIR, "").strip()
    if override:
        return Path(override).expanduser()
    if preferred:
        return Path(preferred).expanduser() / DEFAULT_STATUS_DIRNAME
    try:
        import config

        return config.state_dir() / DEFAULT_STATUS_DIRNAME
    except Exception:  # noqa: BLE001 — 无 config 时退回约定默认路径
        return Path.home() / ".local" / "state" / "colab-lab" / DEFAULT_STATUS_DIRNAME


def status_path_for(
    provider: str, status_dir: str | Path | None = None, *, preferred: str | Path | None = None
) -> Path:
    name = str(provider or "").strip().lower()
    if not valid_provider_name(name):
        raise ValueError(f"非法 provider 名：{provider!r}")
    base = Path(status_dir).expanduser() if status_dir else default_status_dir(preferred)
    return base / f"{name}.json"


def _resolve_publish_path(
    provider: str,
    first: str | Path | None,
) -> Path:
    """publish 的首参可为目录、文件路径或 None。"""
    if first is None:
        return status_path_for(provider)
    p = Path(first).expanduser()
    if p.suffix == ".json":
        return p
    return p / f"{str(provider).strip().lower()}.json"


# —— 归一化（发布与读取共用同一套，保证契约字段恒在）——


def normalize_backend(raw: Any, *, now: float | None = None) -> dict[str, Any] | None:
    """把任意后端行归一到冻结契约字段；无名后端返回 None。"""
    if not isinstance(raw, dict):
        return None
    name = str(
        raw.get("name") or raw.get("backend") or raw.get("id") or raw.get("instance_id") or ""
    ).strip()
    if not name:
        return None
    now_f = time.time() if now is None else float(now)
    state = str(raw.get("state") or raw.get("status") or "").strip().lower()

    health_ok = _bool_or_none(raw.get("health_ok"))
    if health_ok is None and raw.get("probe_failures") is not None:
        health_ok = int(_number(raw.get("probe_failures"), 0)) == 0 and state not in (
            "lost",
            "failed",
        )
    if health_ok is None and isinstance(raw.get("degraded"), bool):
        health_ok = not raw["degraded"]

    sessions_raw = raw.get("sessions") if isinstance(raw.get("sessions"), dict) else {}
    active = _int_or_none(
        sessions_raw.get("active", raw.get("sessions_active", raw.get("session_count")))
    )
    smax = _int_or_none(sessions_raw.get("max", raw.get("sessions_max", raw.get("max_sessions"))))

    lease_raw = raw.get("lease") if isinstance(raw.get("lease"), dict) else None
    expires_at = _int_or_none((lease_raw or {}).get("expires_at", raw.get("expires_at")))
    lease: dict[str, Any] | None = None
    if lease_raw is not None or expires_at:
        remaining = _int_or_none((lease_raw or {}).get("remaining_s"))
        if remaining is None and expires_at:
            remaining = max(0, expires_at - int(now_f))
        lease = {
            "role": str((lease_raw or {}).get("role") or raw.get("role") or ""),
            "remaining_s": remaining,
            "expires_at": expires_at or 0,
        }

    balance_raw = raw.get("balance") if isinstance(raw.get("balance"), dict) else None
    balance: dict[str, Any] | None = None
    if balance_raw is not None:
        balance = {
            "amount": _float_or_none(balance_raw.get("amount")),
            "currency": str(balance_raw.get("currency") or ""),
            "runway_h": _float_or_none(balance_raw.get("runway_h")),
        }

    out: dict[str, Any] = {
        "name": name,
        "state": state,
        "health_ok": health_ok,
        "load": _float_or_none(raw.get("load")),
        "mem_pct": _float_or_none(raw.get("mem_pct")),
        "sessions": {"active": active or 0, "max": smax or 0},
        "lease": lease,
        "balance": balance,
        "region": str(raw.get("region") or ""),
        "size": str(raw.get("size") or ""),
        "instance_id": str(raw.get("instance_id") or raw.get("id") or ""),
    }
    migration_gate = _bool_or_none(raw.get("migration_gate"))
    if migration_gate is not None:
        out["migration_gate"] = migration_gate
    return out


def normalize_event(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, dict):
        return None
    event = str(raw.get("event") or "").strip().lower()
    if event not in LOG_EVENTS:
        event = "info"
    return {
        "ts": int(_number(raw.get("ts"), 0)),
        "event": event,
        "backend": str(raw.get("backend") or raw.get("name") or ""),
        "detail": str(raw.get("detail") or "")[:500],
    }


def normalize_status_doc(raw: Any, *, now: float | None = None) -> dict[str, Any] | None:
    """把任意文档归一为冻结契约形态；provider/kind 不合法返回 None。"""
    if not isinstance(raw, dict):
        return None
    provider = str(raw.get("provider") or "").strip().lower()
    if not valid_provider_name(provider):
        return None
    kind = str(raw.get("kind") or "leased").strip().lower()
    if kind not in PROVIDER_KINDS:
        kind = "leased"
    backends = []
    for row in raw.get("backends") or []:
        backend = normalize_backend(row, now=now)
        if backend is not None:
            backends.append(backend)
    events = []
    for row in raw.get("events") or []:
        event = normalize_event(row)
        if event is not None:
            events.append(event)
    return {
        "provider": provider,
        "kind": kind,
        "updated_at": int(_number(raw.get("updated_at") or raw.get("updated"), 0)),
        "backends": backends,
        "events": events[-MAX_EVENTS:],
    }


def resident_readiness(backend: Any) -> dict[str, Any]:
    """resident 等价三件套：健康 200 / 真会话 / 迁移门。

    - health_200：后端 ``health_ok`` 为真（发布方用真实健康探针结果填充）。
    - real_session：``sessions.active > 0``。
    - migration_gate：后端显式 ``migration_gate`` 布尔（发布方在旧后端排空、
      新后端就绪的迁移检查点置位；未提供则 None 显示为未知）。
    """
    row = backend if isinstance(backend, dict) else {}
    sessions = row.get("sessions") if isinstance(row.get("sessions"), dict) else {}
    return {
        "health_200": _bool_or_none(row.get("health_ok")),
        "real_session": int(_number(sessions.get("active"), 0)) > 0,
        "migration_gate": _bool_or_none(row.get("migration_gate")),
    }


# —— 日志契约 ——


def make_log_record(
    *,
    level: str,
    provider: str,
    backend: str,
    kind: str,
    event: str,
    msg: str,
    session_id: str | None = None,
    ts: float | int | None = None,
) -> dict[str, Any]:
    """构造冻结契约日志行；event 不在词表内直接抛错（防口径漂移）。"""
    event_name = str(event or "").strip().lower()
    if event_name not in LOG_EVENTS:
        raise ValueError(f"未知日志 event：{event!r}（词表：{sorted(LOG_EVENTS)}）")
    kind_name = str(kind or "leased").strip().lower()
    if kind_name not in PROVIDER_KINDS:
        kind_name = "leased"
    record: dict[str, Any] = {
        "ts": int(time.time() if ts is None else ts),
        "level": str(level or "INFO").upper(),
        "provider": str(provider or ""),
        "backend": str(backend or ""),
        "kind": kind_name,
        "event": event_name,
        "msg": str(msg or "")[:1000],
    }
    if session_id:
        record["session_id"] = str(session_id)
    return record


_LEVELS = {"DEBUG": logging.DEBUG, "INFO": logging.INFO, "WARNING": logging.WARNING,
           "ERROR": logging.ERROR, "CRITICAL": logging.CRITICAL}


def emit_log_record(record: dict[str, Any], logger: logging.Logger | None = None) -> None:
    """把契约日志行经 logging_setup 的 logger 发出（未配置 handler 时静默）。

    ``session_id`` 是标识而非凭据：经 logging_setup 出口时不被当作秘密脱敏
    （见 logging_setup 对该键名的豁免），其余字段照常脱敏。
    """
    if logger is None:
        try:
            import logging_setup

            logger = logging_setup.get_logger("provider_status")
        except Exception:  # noqa: BLE001
            logger = logging.getLogger("colab_lab.provider_status")
    level = _LEVELS.get(str(record.get("level") or "INFO").upper(), logging.INFO)
    extra: dict[str, Any] = {
        "provider": record.get("provider", ""),
        "backend": record.get("backend", ""),
        "kind": record.get("kind", ""),
    }
    if record.get("session_id"):
        extra["session_id"] = record["session_id"]
    try:
        import logging_setup

        extra = logging_setup.make_extra(event=str(record.get("event") or "info"), **extra)
    except Exception:  # noqa: BLE001 — 无 logging_setup 时裸 extra 亦可
        extra["event"] = record.get("event", "info")
    logger.log(level, str(record.get("msg") or ""), extra=extra)


def _load_doc(path: Path) -> dict[str, Any] | None:
    try:
        doc = json.loads(path.read_text())
    except (OSError, ValueError):
        return None
    return normalize_status_doc(doc)


def _transition_events(
    prev: dict[str, dict[str, Any]], cur: list[dict[str, Any]], *, ts: int
) -> list[dict[str, Any]]:
    """由前后后端快照差分出生命周期事件（发布点统一生成，控制器无需逐点埋点）。"""
    events: list[dict[str, Any]] = []
    cur_by_name = {str(b["name"]): b for b in cur}
    for b in cur:
        name = str(b["name"])
        old = prev.get(name)
        if old is None:
            events.append({"ts": ts, "event": "onboard", "backend": name,
                           "detail": f"state={b['state']}"})
            continue
        if b["state"] in _TERMINAL_STATES and old["state"] not in _TERMINAL_STATES:
            events.append({"ts": ts, "event": "offboard", "backend": name,
                           "detail": f"state={b['state']}"})
        elif old["state"] not in _ACTIVE_STATES and b["state"] in _ACTIVE_STATES:
            events.append({"ts": ts, "event": "register", "backend": name,
                           "detail": f"state={b['state']}"})
        old_draining = bool((old.get("lease") or {}).get("role") == "draining") or old["state"] == "draining"
        new_draining = bool((b.get("lease") or {}).get("role") == "draining") or b["state"] == "draining"
        if new_draining and not old_draining:
            events.append({"ts": ts, "event": "drain", "backend": name, "detail": "draining"})
        if old.get("health_ok") != b.get("health_ok") and b.get("health_ok") is not None:
            events.append({"ts": ts, "event": "health", "backend": name,
                           "detail": f"health_ok={b['health_ok']}"})
    for name, old in prev.items():
        if name not in cur_by_name and old["state"] not in _TERMINAL_STATES:
            events.append({"ts": ts, "event": "offboard", "backend": name,
                           "detail": "removed"})
    return events


def publish_status(
    provider: str,
    *,
    kind: str,
    backends: Any,
    status_dir: str | Path | None = None,
    preferred: str | Path | None = None,
    events: Any = None,
    now: float | None = None,
    emit_logs: bool = True,
    logger: logging.Logger | None = None,
    on_events: Callable[[list[dict[str, Any]]], None] | None = None,
) -> dict[str, Any]:
    """统一发布：原子写状态 JSON（心跳 + 事件滚动），返回归一化后的文档。

    ``status_dir`` 可为目录或完整 ``.json`` 文件路径。事件由新旧快照差分
    自动生成（onboard/register/drain/offboard/health），``events`` 参数可
    追加发布方显式事件（migrate/error 等）。写失败抛 OSError，由调用方决定
    是否吞掉（控制器发布失败不应影响租约本身，调用方需捕获）。
    """
    provider_name = str(provider or "").strip().lower()
    if not valid_provider_name(provider_name):
        raise ValueError(f"非法 provider 名：{provider!r}")
    kind_name = str(kind or "leased").strip().lower()
    if kind_name not in PROVIDER_KINDS:
        raise ValueError(f"非法 kind：{kind!r}（仅 {PROVIDER_KINDS}）")
    now_f = time.time() if now is None else float(now)
    ts = int(now_f)
    if status_dir is not None:
        path = _resolve_publish_path(provider_name, status_dir)
    elif preferred is not None:
        path = _resolve_publish_path(provider_name, default_status_dir(preferred))
    else:
        path = status_path_for(provider_name)

    prev_doc = _load_doc(path)
    prev_backends: dict[str, dict[str, Any]] = {}
    prev_events: list[dict[str, Any]] = []
    if prev_doc is not None and prev_doc["provider"] == provider_name:
        prev_backends = {str(b["name"]): b for b in prev_doc["backends"]}
        prev_events = list(prev_doc["events"])

    cur_backends = []
    for row in backends or []:
        backend = normalize_backend(row, now=now_f)
        if backend is not None:
            cur_backends.append(backend)

    new_events = _transition_events(prev_backends, cur_backends, ts=ts)
    for row in events or []:
        event = normalize_event(row)
        if event is not None:
            if not event["ts"]:
                event["ts"] = ts
            new_events.append(event)

    doc = {
        "provider": provider_name,
        "kind": kind_name,
        "updated_at": ts,
        "backends": cur_backends,
        "events": (prev_events + new_events)[-MAX_EVENTS:],
    }

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp{os.getpid()}-{threading.get_ident()}-{time.time_ns()}")
    try:
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(doc, fh, ensure_ascii=False, indent=1, allow_nan=False)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass

    if on_events is not None:
        try:
            on_events(new_events)
        except Exception:  # noqa: BLE001 — 回调失败不影响发布结果
            pass
    elif emit_logs:
        for event in new_events:
            try:
                emit_log_record(make_log_record(
                    level="INFO" if event["event"] != "error" else "ERROR",
                    provider=provider_name,
                    backend=event["backend"],
                    kind=kind_name,
                    event=event["event"],
                    msg=str(event.get("detail") or event["event"]),
                    ts=event["ts"] or ts,
                ), logger=logger)
            except Exception:  # noqa: BLE001 — 日志失败不影响发布结果
                pass
    return doc


class ProviderStatusPublisher:
    """有状态发布方门面（resident provisioner / 控制器任选其一使用）。

    内部即 :func:`publish_status` 的薄封装：每次 publish 都从磁盘读旧文档
    做差分，因此进程重启后的第一拍不会误报全体 onboard（旧文档仍在），
    文档被删除后重新出现则确认为新一轮 onboard。
    """

    def __init__(
        self,
        provider: str,
        *,
        kind: str,
        status_dir: str | Path | None = None,
        preferred: str | Path | None = None,
        _path_resolver: Callable[[], str | Path | None] | None = None,
    ) -> None:
        provider_name = str(provider or "").strip().lower()
        if not valid_provider_name(provider_name):
            raise ValueError(f"非法 provider 名：{provider!r}")
        if str(kind).lower() not in PROVIDER_KINDS:
            raise ValueError(f"非法 kind：{kind!r}（仅 {PROVIDER_KINDS}）")
        self.provider = provider_name
        self.kind = str(kind).lower()
        self.status_dir = status_dir
        self.preferred = preferred
        self._path_resolver = _path_resolver
        self._lock = threading.Lock()
        self._pending: list[dict[str, Any]] = []

    def _target(self) -> str | Path | None:
        if self._path_resolver is not None:
            return self._path_resolver()
        return self.status_dir

    def publish(self, backends: Any, *, events: Any = None, now: float | None = None) -> dict[str, Any]:
        with self._lock:
            target = self._target()
            merged = list(self._pending) + list(events or [])
            kwargs: dict[str, Any] = {"kind": self.kind, "backends": backends, "events": merged, "now": now}
            if target is not None:
                kwargs["status_dir"] = target
                doc = publish_status(self.provider, preferred=None, **kwargs)
                self._pending = []
                return doc
            doc = publish_status(self.provider, preferred=self.preferred, **kwargs)
            self._pending = []
            return doc

    def record_event(self, event: str, backend: str, detail: str = "", *, ts: float | None = None) -> dict[str, Any]:
        """显式事件入口：先记入待发布队列，随下一次 publish 一并落盘（同时发契约日志）并返回日志行。"""
        record = make_log_record(
            level="ERROR" if event == "error" else "INFO",
            provider=self.provider, backend=backend, kind=self.kind,
            event=event, msg=detail, ts=ts,
        )
        with self._lock:
            self._pending.append({"ts": record["ts"], "event": event, "backend": backend, "detail": detail})
        return record


# —— 发现与聚合（admin 读取侧）——


def discover_status_docs(dirs: Any) -> list[dict[str, Any]]:
    """扫描状态目录（可多个，靠前者优先），返回按 provider 名排序的文档列表。

    非法 JSON / 非契约文档静默跳过；同一 provider 在多个目录出现时仅保留
    第一个目录的版本（显式配置的目录优先于约定目录）。目录不存在按空处理。
    """
    if isinstance(dirs, (str, Path)):
        dirs = [dirs]
    found: dict[str, dict[str, Any]] = {}
    for entry in dirs or []:
        if not entry:
            continue
        base = Path(entry).expanduser()
        try:
            files = sorted(base.glob("*.json"))
        except OSError:
            continue
        for path in files:
            if path.name.startswith("."):
                continue
            doc = _load_doc(path)
            if doc is None or doc["provider"] in found:
                continue
            found[doc["provider"]] = doc
    return [found[name] for name in sorted(found)]


def mark_stale(doc: dict[str, Any], *, now: float | None = None, stale_s: float = STALE_S) -> dict[str, Any]:
    """标注 stale/degraded：updated_at 距今超过阈值（默认 120s）即 degraded。

    不改写后端原始 state（保留发布方最后已知状态），仅附加标注字段。
    """
    now_f = time.time() if now is None else float(now)
    out = dict(doc)
    updated_at = int(_number(doc.get("updated_at"), 0))
    age = int(now_f) - updated_at if updated_at else None
    stale = age is None or age > stale_s
    out["stale"] = stale
    out["age_s"] = age
    out["degraded"] = bool(stale or doc.get("degraded"))
    backends = []
    for backend in doc.get("backends") or []:
        row = dict(backend)
        if stale:
            row["degraded"] = True
        backends.append(row)
    out["backends"] = backends
    return out


def aggregate_status_docs(docs: Any, *, now: float | None = None) -> dict[str, Any]:
    """聚合多 provider 文档：逐个标 stale，事件合并按 ts 升序取最近 50 条。"""
    now_f = time.time() if now is None else float(now)
    providers = [mark_stale(normalize_status_doc(doc, now=now_f) or {}, now=now_f)
                 for doc in docs or []]
    providers = [p for p in providers if p.get("provider")]
    events: list[dict[str, Any]] = []
    for provider in providers:
        for event in provider.get("events") or []:
            row = dict(event)
            row.setdefault("provider", provider["provider"])
            row.setdefault("kind", provider["kind"])
            events.append(row)
    events.sort(key=lambda e: int(_number(e.get("ts"), 0)))
    return {
        "generated_at": int(now_f),
        "providers": providers,
        "events": events[-50:],
    }


# —— legacy 三池兼容映射（一版，退役计划见 reports/plug-admin-ui-20261206.md）——


def backend_from_card(card: Any, *, now: float | None = None) -> dict[str, Any] | None:
    """legacy 租约卡（admin_pools.build_card 输出）→ 冻结契约 backend。"""
    if not isinstance(card, dict):
        return None
    rec = dict(card)
    budget = rec.get("budget") if isinstance(rec.get("budget"), dict) else {}
    if not isinstance(rec.get("balance"), dict) and int(_number(budget.get("limit"), 0)) > 0:
        # starts/deploys 日预算是 balance 的一种呈现：amount=今日剩余次数。
        rec["balance"] = {
            "amount": max(0.0, _number(budget.get("limit"), 0) - _number(budget.get("used"), 0)),
            "currency": "starts",
            "runway_h": None,
        }
    return normalize_backend(rec, now=now)


def doc_from_legacy_snapshot(
    snap: Any, *, provider_name: str | None = None, now: float | None = None
) -> dict[str, Any] | None:
    """legacy 单池快照 → 冻结契约文档（兼容映射专用）。

    ``provider_name`` 允许把 legacy 池名映射到控制器规范名（如 survival 池
    对应 colab 控制器）；缺省沿用快照的 provider 字段。
    survival_log 尾部事件转译为契约 events（词表外事件归为 info，detail
    保留原文事件名）。
    """
    if not isinstance(snap, dict):
        return None
    provider = str(provider_name or snap.get("provider") or "").strip().lower()
    if not valid_provider_name(provider):
        return None
    now_f = time.time() if now is None else float(now)
    backends = []
    for card in snap.get("leases") or []:
        backend = backend_from_card(card, now=now_f)
        if backend is not None:
            backends.append(backend)
    events = []
    for row in snap.get("survival_log") or []:
        if not isinstance(row, dict):
            continue
        raw_event = str(row.get("event") or "")
        events.append({
            "ts": int(_number(row.get("ts"), 0)),
            "event": "health" if raw_event in ("alive", "active", "running") else "info",
            "backend": "",
            "detail": raw_event,
        })
    return {
        "provider": provider,
        "kind": str(snap.get("kind") or "leased").lower(),
        "updated_at": int(_number(snap.get("generated_at"), int(now_f))),
        "backends": backends,
        "events": events,
    }
