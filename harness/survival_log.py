"""SNT1 生存日志：事件 schema + JSONL 追加写入器 + 折叠 + sessions join。

设计契约（与 SNT-2 估计器对齐）：
- 事件源为 append-only JSONL，每行一个事件，字段：
  ts(epoch float), ts_iso, provider, account, lease_id, seq(每租约单调), event, data{}。
- 写入器幂等：同一 (lease_id, seq) 重复写入为空操作（返回 False）。
- 每行写入后 flush + fsync；打开时修复截断尾行（读侧容忍，写侧截断）。
- 折叠（fold）把一条租约的事件序列聚合成完整生存记录。
- 会话桥接：sessions.jsonl 按 lease_id join，checkpoint_loss_min 为近似口径。
- 所有写入失败只记日志，绝不阻断租约主流程（见 record()）。
"""

from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

# —— 事件名 ——
EVENT_REGISTER_START = "register_start"  # 起租：push/deploy/create 落地
EVENT_QUEUED = "queued"                  # 观察到排队/部署中
EVENT_RUNNING = "running"                # 平台侧已 running（kaggle kernel running）
EVENT_ACTIVE = "active"                  # 注册完成（bridge serve 心跳到位）
EVENT_WAKE = "wake"                      # modelscope sleeping 唤醒（同代重建）
EVENT_ALIVE = "alive"                    # 存活心跳（探活成功）
EVENT_DRAINING = "draining"              # 主动排空开始
EVENT_DEATH = "death"                    # 终态：退休/丢失
EVENT_SUCCESSOR = "successor_start"      # 接班租约已起（写在旧租约上）

PROVIDERS = ("kaggle", "colab", "modelscope")

#: 计划性退休原因（regime=planned）；其余死亡原因归 regime=lost。
PLANNED_CAUSES = frozenset({"drained", "session_max", "stopped", "rotate", "ttl", "manual"})

ENV_LOG_PATH = "SURVIVAL_LOG_PATH"
ENV_SESSIONS_PATH = "SURVIVAL_SESSIONS_PATH"
DEFAULT_FILENAME = "survival-events.jsonl"
DEFAULT_SESSIONS_FILENAME = "sessions.jsonl"
_PROVIDER_FILENAMES = {
    "kaggle": "kaggle-survival.jsonl",
    "colab": "colab-survival.jsonl",
    "modelscope": "modelscope-survival.jsonl",
}


def default_log_path(provider: str | None = None) -> Path:
    """返回 provider 专属默认路径；显式环境覆盖保留兼容性。"""
    raw = os.environ.get(ENV_LOG_PATH)
    if raw:
        return Path(raw).expanduser()
    filename = _PROVIDER_FILENAMES.get(provider or "", DEFAULT_FILENAME)
    return Path.home() / ".local" / "state" / "colab-lab" / filename


def default_sessions_path() -> Path:
    raw = os.environ.get(ENV_SESSIONS_PATH)
    if raw:
        return Path(raw).expanduser()
    try:
        import config

        return config.state_dir() / DEFAULT_SESSIONS_FILENAME
    except Exception:  # noqa: BLE001
        return Path.home() / ".local" / "state" / "colab-lab" / DEFAULT_SESSIONS_FILENAME


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="milliseconds")


def _parse_line(line: str) -> dict[str, Any] | None:
    """解析一行事件；非法行（含截断尾行）返回 None。"""
    line = line.strip()
    if not line:
        return None
    try:
        obj = json.loads(line)
    except (json.JSONDecodeError, ValueError):
        return None
    return obj if isinstance(obj, dict) else None


class SurvivalEventLog:
    """append-only JSONL 事件写入器（幂等 + fsync + 尾行截断容忍）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path).expanduser()
        self._lock = threading.Lock()
        self._seqs: dict[str, int] = {}
        self._repair_tail()

    # —— 尾行修复与索引 ——

    def _repair_tail(self) -> None:
        """打开时修复文件尾部：无换行结尾的残缺行截掉，完整但无换行的行补换行。"""
        if not self.path.exists():
            return
        data = self.path.read_bytes()
        if not data:
            return
        if data.endswith(b"\n"):
            head, tail = data, b""
        else:
            cut = data.rfind(b"\n")
            head, tail = data[: cut + 1], data[cut + 1 :]
            if tail.strip():
                if _parse_line(tail.decode("utf-8", "replace")) is not None:
                    head = data + b"\n"  # 完整行缺换行：补上
                # 否则 tail 是截断行：直接丢弃（截断到 head）
            if head != data:
                tmp = self.path.with_suffix(self.path.suffix + ".tmp")
                tmp.write_bytes(head)
                os.replace(tmp, self.path)
        for line in head.decode("utf-8", "replace").splitlines():
            ev = _parse_line(line)
            if ev is None:
                continue
            lid = str(ev.get("lease_id") or "")
            seq = ev.get("seq")
            if lid and isinstance(seq, int):
                self._seqs[lid] = max(self._seqs.get(lid, 0), seq)

    # —— 写入 ——

    def append(
        self,
        provider: str,
        account: str,
        lease_id: str,
        event: str,
        data: dict[str, Any] | None = None,
        *,
        ts: float | None = None,
        seq: int | None = None,
    ) -> bool:
        """追加一个事件；返回是否真正写入。

        幂等：显式 seq <= 该租约已有最大 seq 时为空操作（返回 False）；
        未给 seq 时自动分配 max+1。每行 flush + fsync。
        """
        if not lease_id:
            return False
        ts = float(ts) if ts is not None else time.time()
        with self._lock:
            cur = self._seqs.get(lease_id, 0)
            if seq is not None and int(seq) <= cur:
                return False
            if seq is None:
                seq = cur + 1
            rec = {
                "ts": ts,
                "ts_iso": _iso(ts),
                "provider": provider,
                "account": account,
                "lease_id": lease_id,
                "seq": int(seq),
                "event": event,
                "data": data or {},
            }
            line = json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n"
            self.path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.path, "ab") as fh:
                fh.write(line.encode("utf-8"))
                fh.flush()
                os.fsync(fh.fileno())
            self._seqs[lease_id] = int(seq)
            return True

    # —— 读取 ——

    def events(self, lease_id: str | None = None) -> list[dict[str, Any]]:
        """读出全部事件（跳过非法/截断行）；可按 lease_id 过滤。"""
        if not self.path.exists():
            return []
        out: list[dict[str, Any]] = []
        for line in self.path.read_text(encoding="utf-8", errors="replace").splitlines():
            ev = _parse_line(line)
            if ev is None:
                continue
            if lease_id is not None and ev.get("lease_id") != lease_id:
                continue
            out.append(ev)
        return out

    def lease_ids(self) -> list[str]:
        seen: dict[str, None] = {}
        for ev in self.events():
            lid = str(ev.get("lease_id") or "")
            if lid:
                seen.setdefault(lid, None)
        return list(seen)

    # —— 折叠 ——

    def fold(
        self,
        lease_id: str,
        sessions: Iterable[dict[str, Any]] | None = None,
        *,
        now: float | None = None,
    ) -> dict[str, Any]:
        """把一条租约的事件序列折叠成完整生存记录。"""
        evs = sorted(self.events(lease_id), key=lambda e: (e.get("seq") or 0, e.get("ts") or 0))
        now = float(now) if now is not None else time.time()
        provider = ""
        account = ""
        generation = None
        quota_tier = None
        t_push = t_queued = t_running = t_register = None
        last_alive = None
        first_dead_probe = None
        t_draining = None
        death: dict[str, Any] | None = None
        successor: dict[str, Any] | None = None
        pi_version = None
        busy: list[list[float]] = []
        span_start: float | None = None
        for ev in evs:
            provider = provider or str(ev.get("provider") or "")
            account = account or str(ev.get("account") or "")
            ts = float(ev.get("ts") or 0)
            name = str(ev.get("event") or "")
            data = ev.get("data") if isinstance(ev.get("data"), dict) else {}
            if data.get("pi_version"):
                pi_version = pi_version or str(data["pi_version"])
            if data.get("generation") is not None and generation is None:
                generation = data["generation"]
            if data.get("quota_tier") is not None and quota_tier is None:
                quota_tier = data["quota_tier"]
            if name == EVENT_REGISTER_START and t_push is None:
                t_push = ts
            if name == EVENT_RUNNING and t_running is None:
                t_running = ts
            elif name == EVENT_WAKE and t_push is None:
                t_push = ts
            elif name == EVENT_QUEUED and t_queued is None:
                t_queued = ts
            elif name == EVENT_ACTIVE:
                if t_register is None:
                    t_register = ts
                if span_start is None:
                    span_start = ts
            elif name == EVENT_ALIVE:
                last_alive = ts if last_alive is None else max(last_alive, ts)
            elif name == EVENT_DRAINING and t_draining is None:
                t_draining = ts
            elif name == EVENT_DEATH:
                if first_dead_probe is None:
                    first_dead_probe = ts
                if death is None:
                    death = {"ts": ts, "cause": str(data.get("cause") or ""), "lost": bool(data.get("lost"))}
            elif name == EVENT_SUCCESSOR:
                successor = {"ts": ts, "lease_id": str(data.get("successor_id") or ""),
                             "gap_s": data.get("gap_s")}
        end = None
        if death is not None:
            end = death["ts"]
        elif t_draining is not None:
            end = t_draining
        elif span_start is not None:
            end = now
        if span_start is not None and end is not None and end >= span_start:
            busy.append([span_start, end])
        queue_s = 0.0
        if t_push is not None:
            if t_running is not None:
                queue_s = max(0.0, t_running - t_push)
            elif t_queued is not None and t_register is not None:
                queue_s = max(0.0, t_register - t_push)
        register_s = max(0.0, t_register - t_push) if (t_register is not None and t_push is not None) else None
        t_death = death["ts"] if death else None
        death_interval = (t_death - t_register) if (t_death is not None and t_register is not None) else None
        successor_gap = None
        if successor is not None:
            successor_gap = successor["gap_s"]
            if successor_gap is None and t_death is not None:
                successor_gap = max(0.0, successor["ts"] - t_death)
        sess = [s for s in (sessions or []) if str(s.get("lease_id") or "") == lease_id]
        for s in sess:
            pv = s.get("pi_version")
            if pv and not pi_version:
                pi_version = str(pv)
        checkpoint_loss_min = None
        if t_death is not None and sess:
            losses = []
            for s in sess:
                start = float(s.get("started_at") or 0)
                if start and start > t_death:
                    continue
                anchor = float(s.get("last_checkpoint_at") or start or t_death)
                losses.append(max(0.0, (t_death - anchor) / 60.0))
            checkpoint_loss_min = max(losses) if losses else 0.0
        if death is None:
            regime = "active"
        elif death["lost"] or death["cause"] not in PLANNED_CAUSES:
            regime = "lost"
        else:
            regime = "planned"
        ref = t_death if t_death is not None else now
        starts_24h = self._count_starts_24h(provider, account, ref)
        successor_row = None
        if successor is not None:
            successor_row = {
                "lease_id": successor["lease_id"],
                "gap_s": round(float(successor_gap), 3) if successor_gap is not None else None,
            }
        session_rows = [
            {
                "session_id": s.get("session_id"),
                "started_at": s.get("started_at"),
                "ended_at": s.get("ended_at"),
                "last_checkpoint_at": s.get("last_checkpoint_at"),
                "pi_version": s.get("pi_version"),
            }
            for s in sess
        ]
        setup_s = round(register_s, 3) if register_s is not None else None
        return {
            # Design §3 canonical 17-field survival record.
            "lease_id": lease_id,
            "provider": provider,
            "account": account,
            "generation": generation,
            "t_allocate": t_push,
            "t_kernel_start": t_running,
            "queue_s": round(queue_s, 3),
            "t_register": t_register,
            "setup_s": setup_s,
            "state_timeline": busy,
            "starts_24h_at_alloc": starts_24h,
            "quota_tier": quota_tier,
            "last_alive_probe": last_alive,
            "first_dead_probe": first_dead_probe,
            "death_cause": death["cause"] if death else None,
            "successor": successor_row,
            "sessions": session_rows,
            # Historical aliases and derived fields retained for existing readers.
            "register_s": setup_s,
            "last_alive": last_alive,
            "death_interval": round(death_interval, 3) if death_interval is not None else None,
            "successor_gap": round(float(successor_gap), 3) if successor_gap is not None else None,
            "busy_timeline": busy,
            "starts_24h": starts_24h,
            "checkpoint_loss_min": round(checkpoint_loss_min, 3) if checkpoint_loss_min is not None else None,
            "pi_version": pi_version,
            "regime": regime,
        }

    def _count_starts_24h(self, provider: str, account: str, ref: float) -> int:
        if not provider or not account:
            return 0
        n = 0
        for ev in self.events():
            if ev.get("event") != EVENT_REGISTER_START:
                continue
            if ev.get("provider") != provider or ev.get("account") != account:
                continue
            if float(ev.get("ts") or 0) >= ref - 86400.0:
                n += 1
        return n

    def fold_all(
        self,
        sessions: Iterable[dict[str, Any]] | None = None,
        *,
        now: float | None = None,
    ) -> dict[str, dict[str, Any]]:
        sess = list(sessions or [])
        return {lid: self.fold(lid, sess, now=now) for lid in self.lease_ids()}


# —— schema 校验 ——

EVENT_FIELDS = ("ts", "ts_iso", "provider", "account", "lease_id", "seq", "event", "data")


def validate_event(ev: dict[str, Any]) -> list[str]:
    """校验事件字段契约；返回缺陷列表（空列表=合法）。"""
    errs: list[str] = []
    for f in EVENT_FIELDS:
        if f not in ev:
            errs.append(f"missing:{f}")
    if "provider" in ev and ev["provider"] not in PROVIDERS:
        errs.append(f"bad_provider:{ev.get('provider')}")
    seq = ev.get("seq")
    if "seq" in ev and (not isinstance(seq, int) or seq < 1):
        errs.append(f"bad_seq:{seq}")
    if "ts" in ev and not isinstance(ev["ts"], (int, float)):
        errs.append(f"bad_ts:{ev.get('ts')}")
    if "data" in ev and not isinstance(ev["data"], dict):
        errs.append("bad_data")
    return errs


# —— sessions 桥接 ——


def load_sessions(path: str | Path) -> list[dict[str, Any]]:
    """读取 bridge sessions.jsonl；跳过非法/截断行。行契约：
    session_id, lease_id, provider, account, started_at, ended_at,
    last_checkpoint_at, pi_version。"""
    p = Path(path).expanduser()
    if not p.exists():
        return []
    out: list[dict[str, Any]] = []
    for line in p.read_text(encoding="utf-8", errors="replace").splitlines():
        obj = _parse_line(line)
        if obj is None:
            continue
        out.append(obj)
    return out


def fold_file(
    log_path: str | Path,
    sessions_path: str | Path | None = None,
    *,
    now: float | None = None,
) -> dict[str, dict[str, Any]]:
    """从事件文件 + 可选 sessions 文件折叠出全部生存记录。"""
    log = SurvivalEventLog(log_path)
    sessions = load_sessions(sessions_path) if sessions_path else []
    return log.fold_all(sessions, now=now)


# —— 顶层入口：供三源租约控制器接入，失败绝不阻断主流程 ——

_LOGS: dict[str, SurvivalEventLog] = {}
_LOGS_LOCK = threading.Lock()


def get_log(path: str | Path | None = None, provider: str | None = None) -> SurvivalEventLog:
    """按路径缓存 SurvivalEventLog（进程内单例）。"""
    p = str(Path(path).expanduser()) if path else str(default_log_path(provider))
    with _LOGS_LOCK:
        log = _LOGS.get(p)
        if log is None:
            log = SurvivalEventLog(p)
            _LOGS[p] = log
        return log


def record(
    provider: str,
    account: str,
    lease_id: str,
    event: str,
    data: dict[str, Any] | None = None,
    *,
    ts: float | None = None,
    path: str | Path | None = None,
) -> bool:
    """三源钩子统一入口：写入一条生存事件。任何异常都只返回 False。"""
    try:
        return get_log(path, provider).append(provider, account, lease_id, event, data, ts=ts)
    except Exception:  # noqa: BLE001 — 生存日志永不阻断租约主流程
        return False


def _main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="SNT1 survival log 工具")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_fold = sub.add_parser("fold", help="折叠事件文件为生存记录 JSON")
    p_fold.add_argument("events")
    p_fold.add_argument("--sessions", default="")
    p_fold.add_argument("--now", type=float, default=0.0)
    args = parser.parse_args(argv)
    if args.cmd == "fold":
        now = args.now or None
        recs = fold_file(args.events, args.sessions or None, now=now)
        print(json.dumps(recs, ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(_main())
