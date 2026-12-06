#!/usr/bin/env python3
"""Shared sentinel lease policy and marker handling.

The marker is intentionally small and provider neutral.  The current format is::

    {"leases": {"lease-id": {"provider": "kaggle", "slot": 2,
                                "mode": "busy", "since": 1730000000}}}

A legacy ``{"lease_id": "..."}`` marker is accepted as a single lease.  This
module has no provider API side effects; controllers decide how to apply the
returned policy.
"""

from __future__ import annotations

import json
import os
import time
from importlib.metadata import PackageNotFoundError
from importlib.metadata import version as _dist_version
from pathlib import Path
from typing import Any

SENTINEL_STATE_ENV = "COLAB_LAB_SENTINEL_STATE"
DEFAULT_SENTINEL_STATE = "~/.local/state/colab-lab/kaggle-sentinel.json"
SURVIVAL_LOG_ENV = "COLAB_LAB_SURVIVAL_LOG"
SENTINEL_MAX_AGE_S = 14 * 24 * 3600
SENTINEL_DEATH_LIMIT = 20
KAGGLE_SENTINEL_MAX_S = 13 * 3600
LEASE_LOST = "lost"
RECORD_MODE_PROVIDERS = frozenset({"modelscope"})
COLAB_SENTINEL_ACCOUNTS = ("cozzy1147", "cozzy1180")
PI_VERSION_ENV = "PI_VERSION"
EVENT_LOG_ENV = "COLAB_LAB_SENTINEL_EVENT_LOG"
#: 哨兵接线事件名（V3 调和）：接线点一律经 SNT-1 ``survival_log.record`` 落到统一
#: 生存日志，不开旁路文件、不新造并行通道。
SENTINEL_EVENT_REGIME = "regime"        # 租约起始时的哨兵 regime 记账（record 模式只观测）
SENTINEL_EVENT_LOST = "sentinel_lost"   # 哨兵租约 lost 且 successor 已抑制（非 EVENT_DEATH，避免与 _retire 已写的 death 行重复计数）


def _number(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def state_path(path: str | Path | None = None) -> Path:
    return Path(path or os.environ.get(SENTINEL_STATE_ENV, DEFAULT_SENTINEL_STATE)).expanduser()


def normalize_marker(doc: Any) -> dict[str, Any]:
    """Return a v2 marker shape while preserving disabled metadata."""
    if not isinstance(doc, dict):
        return {"leases": {}}
    leases = doc.get("leases")
    if isinstance(leases, dict):
        rows = {
            str(lease_id): dict(row)
            for lease_id, row in leases.items()
            if isinstance(row, dict) and str(lease_id)
        }
    else:
        rows = {}
    # Legacy host patch format: lease_id plus optional provider/slot/mode/since.
    legacy_id = str(doc.get("lease_id") or "").strip()
    if legacy_id and legacy_id not in rows:
        rows[legacy_id] = {
            "provider": str(doc.get("provider") or "kaggle"),
            "slot": int(_number(doc.get("slot"), 0)),
            "mode": str(doc.get("mode") or "busy"),
            "since": _number(doc.get("since") or doc.get("started"), 0),
        }
    out = dict(doc)
    out.pop("lease_id", None)
    out["leases"] = rows
    return out


def load_marker(path: str | Path | None = None) -> dict[str, Any]:
    try:
        doc = json.loads(state_path(path).read_text())
    except (OSError, ValueError):
        return {"leases": {}}
    return normalize_marker(doc)


def marker_lease(doc: Any, lease_id: str) -> dict[str, Any] | None:
    rows = normalize_marker(doc).get("leases", {})
    row = rows.get(str(lease_id))
    return dict(row) if isinstance(row, dict) else None


def is_sentinel(rec: dict[str, Any] | None, marker: Any = None) -> bool:
    if not isinstance(rec, dict):
        return False
    if bool(rec.get("sentinel")):
        return True
    if marker is not None and marker_lease(marker, str(rec.get("id") or "")) is not None:
        return True
    return False


def sentinel_provider(rec: dict[str, Any]) -> str:
    provider = str(rec.get("provider") or rec.get("kind") or "").lower()
    if provider in {"kaggle", "modelscope", "colab"}:
        return provider
    backend = str(rec.get("backend") or "").lower()
    return next((name for name in ("kaggle", "modelscope", "colab") if name in backend), "")


def sentinel_policy(rec: dict[str, Any], now: float | None = None) -> dict[str, Any]:
    """Compute sentinel lifecycle fields without changing the record."""
    started = _number(rec.get("started") or rec.get("created") or now, 0)
    provider = sentinel_provider(rec)
    existing_expiry = _number(rec.get("expires_at"), 0)
    if provider == "kaggle" and started:
        expires_at = int(started + KAGGLE_SENTINEL_MAX_S)
    else:
        expires_at = int(existing_expiry)
    return {
        "expires_at": expires_at,
        "drain_at": int(expires_at),
        "skip_drain": provider in {"kaggle", "modelscope", "colab"},
        "skip_successor_preopen": True,
    }


def sentinel_slot(max_concurrent: int, enabled: bool = True, configured_slot: int | None = None) -> int | None:
    """Return the default sentinel slot (zero based), or None when disabled."""
    if not enabled or int(max_concurrent) < 3:
        return None
    return 2 if configured_slot is None else max(0, int(configured_slot))


def generation_mode(generation: int, busy_on_even: bool = True) -> str:
    even = int(generation) % 2 == 0
    return "busy" if even == bool(busy_on_even) else "idle"


def colab_sentinel_account(account: str, accounts: list[str] | tuple[str, ...] = ()) -> bool:
    configured = set(accounts or COLAB_SENTINEL_ACCOUNTS)
    return str(account) in configured


def provider_mode(provider: str) -> str:
    """``record`` providers (modelscope) only observe; takeover stays off."""
    return "record" if str(provider).lower() in RECORD_MODE_PROVIDERS else "sentinel"


def takeover_allowed(rec: dict[str, Any], marker: Any = None) -> bool:
    """Sentinel takeover (接班) fires only after the lease is lost.

    Record-mode providers (modelscope) never trigger a takeover; the marker
    only records state there.
    """
    if not is_sentinel(rec, marker):
        return False
    if provider_mode(sentinel_provider(rec)) == "record":
        return False
    return str(rec.get("status") or "").lower() == LEASE_LOST


def drain_exempt(rec: dict[str, Any], marker: Any = None) -> bool:
    """Colab sentinel accounts are exempt from drain (排空豁免).

    When ``marker`` is provided the marker is the single authority: the lease
    must additionally have a matching ``provider: colab`` row in the marker.
    A missing/empty marker authorises nothing (behaviour stays identical to the
    pre-wiring baseline), and a lease record's historical ``sentinel`` /
    ``skip_drain`` flags can never re-enable the exemption on their own.

    Without ``marker`` the legacy account-only check is kept for direct callers
    (e.g. ``mark_colab_sentinel``) that operate on a live record.
    """
    if sentinel_provider(rec) != "colab":
        return False
    account = str(rec.get("account") or rec.get("id") or "")
    if not colab_sentinel_account(account):
        return False
    if marker is None:
        return True
    rows = normalize_marker(marker).get("leases", {})
    if not rows:
        return False
    rid = str(rec.get("id") or "")
    for key in (rid, account):
        if not key:
            continue
        row = rows.get(key)
        if isinstance(row, dict) and str(row.get("provider") or "colab").lower() == "colab":
            return True
    return False


def mark_colab_sentinel(rec: dict[str, Any]) -> dict[str, Any]:
    """Mark a Colab lease record as a sentinel account (drain-exempt)."""
    if drain_exempt(rec):
        account = str(rec.get("account") or rec.get("id") or "")
        rec["sentinel"] = True
        rec["skip_drain"] = True
        rec["sentinel_account"] = account
    return rec


def kaggle_sentinel_mode(rec: dict[str, Any]) -> str:
    """busy/idle rotates by generation for the Kaggle sentinel slot."""
    return generation_mode(int(_number(rec.get("generation"), 0)))


def survival_death_count(path: str | Path | None, provider: str, mode: str) -> int:
    """Count death/lost rows for one provider/mode; missing logs mean zero."""
    if not path:
        path = os.environ.get(SURVIVAL_LOG_ENV, "")
    if not path:
        return 0
    count = 0
    try:
        lines = Path(path).expanduser().read_text().splitlines()
    except OSError:
        return 0
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if not isinstance(row, dict):
            continue
        if str(row.get("provider") or row.get("kind") or "").lower() != str(provider).lower():
            continue
        if str(row.get("mode") or "").lower() != str(mode).lower():
            continue
        event = str(row.get("event") or row.get("type") or row.get("status") or "").lower()
        if event in {"death", "lost", "failed", "dead", "survival_death"} or row.get("dead") is True:
            count += 1
    return count


def disabled_reason(
    rec: dict[str, Any], now: float, *, death_count: int, enabled_since: float | None = None
) -> str:
    if death_count >= SENTINEL_DEATH_LIMIT:
        return f"death_count>={SENTINEL_DEATH_LIMIT}"
    since = _number(enabled_since if enabled_since is not None else rec.get("sentinel_since"), 0)
    if since and now - since >= SENTINEL_MAX_AGE_S:
        return "enabled_for_14_days"
    return ""


def apply_policy(rec: dict[str, Any], now: float | None = None) -> dict[str, Any]:
    """Apply computed policy fields to an internal lease record."""
    if not is_sentinel(rec):
        return rec
    policy = sentinel_policy(rec, now)
    rec.update(policy)
    rec["sentinel"] = True
    rec.setdefault("sentinel_mode", "busy")
    return rec


def should_disable(
    rec: dict[str, Any], now: float, *, death_count: int, enabled_since: float | None = None
) -> bool:
    """Stop counting once a layer hits SENTINEL_DEATH_LIMIT deaths or 14 days."""
    return bool(disabled_reason(rec, now, death_count=death_count, enabled_since=enabled_since))


def detect_pi_version() -> str:
    """Best-effort pi version: env first, then installed package metadata."""
    env_version = str(
        os.environ.get(PI_VERSION_ENV) or os.environ.get("COLAB_LAB_PI_VERSION") or ""
    ).strip()
    if env_version:
        return env_version
    for dist in ("pi-coding-agent", "@earendil-works/pi-coding-agent"):
        try:
            return _dist_version(dist)
        except PackageNotFoundError:
            continue
    return ""


def record_event(
    path: str | Path | None,
    *,
    event: str,
    provider: str = "",
    lease_id: str = "",
    mode: str = "",
    regime: str = "",
    pi_version: str | None = None,
    now: float | None = None,
    **extra: Any,
) -> dict[str, Any]:
    """Legacy helper: append one JSONL row carrying pi_version and regime fields.

    V3 调和（SNT-3 接线合入）：生产接线点**不得**再走本函数写旁路文件
    （``COLAB_LAB_SENTINEL_EVENT_LOG`` 未设时事件会被静默丢弃）。租约接线统一经
    SNT-1 ``survival_log.record`` 发出，本函数仅保留给离线单测/工具直调。
    """
    row: dict[str, Any] = {
        "ts": int(now if now is not None else time.time()),
        "event": str(event),
        "provider": str(provider),
        "lease_id": str(lease_id),
        "mode": str(mode),
        "regime": str(regime),
        "pi_version": str(pi_version if pi_version is not None else detect_pi_version()),
    }
    row.update(extra)
    raw = str(path) if path else os.environ.get(EVENT_LOG_ENV, "")
    if not raw:
        return row
    target = Path(raw).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
    return row


def regime_event(
    path: str | Path | None,
    regime: str,
    *,
    provider: str = "",
    lease_id: str = "",
    mode: str = "",
    pi_version: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Record a regime change event with pi_version attached."""
    return record_event(
        path,
        event="regime",
        provider=provider,
        lease_id=lease_id,
        mode=mode,
        regime=regime,
        pi_version=pi_version,
        now=now,
    )
