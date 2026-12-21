#!/usr/bin/env python3
"""Colab 补位部署后验收 canary：active>=4 且 relay>=4 持续 30 分钟。

三态与既有 deploy canary 一致：
  * 0 = PASS：出现连续 30 分钟（默认 window=1800s）所有样本 active>=4 且 relay>=4；
  * 1 = FAIL：任一真观测样本低于阈值（确定失败优先于未知）；
  * 3 = UNKNOWN：文件缺失/过期/口径不可确认，或连续窗口不足 30 分钟。

口径（与 bridge 侧供给水位同源）：
  * active：provider-status/colab.json（新鲜度按 provider_status.STALE_S）中
    state == "active" 的后端行数；等价于 bridge `providerActiveByPool`。
  * relay：relay-status.json（新鲜度按 rotation_controller.RELAY_STATUS_MAX_AGE_S）
    的 groups[].agents/members/backends 归属到 colab 池的注册数；等价于 bridge
    `internal/bridgedb/supply_watermark.go::relayAgentsByPool` 的归属算法。
  * relay_agents 不能由 provider active 推出（bridge 实测 active=4 relay=1）。

用法：
  python3 -m harness replenish-canary                 # 现场连续采样 30 分钟
  python3 -m harness replenish-canary --dry-run       # 只读单次采样（不睡；不判 PASS）
  python3 -m harness replenish-canary --replay FILE   # 重放样本 JSONL 判 30 分钟窗口
"""

from __future__ import annotations

import argparse
import json
import math
import sys
import time
from pathlib import Path
from typing import Any

HARNESS_DIR = Path(__file__).resolve().parent
if str(HARNESS_DIR) not in sys.path:
    sys.path.insert(0, str(HARNESS_DIR))

import provider_status as ps  # noqa: E402
import rotation_controller as rc  # noqa: E402

PASS_EXIT = 0
FAIL_EXIT = 1
UNKNOWN_EXIT = 3
DEFAULT_ACTIVE_THRESHOLD = 4
DEFAULT_RELAY_THRESHOLD = 4
DEFAULT_WINDOW_S = 30 * 60.0
DEFAULT_INTERVAL_S = 15.0
DEFAULT_MAX_GAP_S = 180.0
POOL_COLAB = "colab"


def default_provider_status_path() -> Path:
    return ps.status_path_for("colab")


def default_relay_status_path() -> Path:
    return rc.default_relay_status_path()


def _number(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    return None


def _classify_supply_pool(name: Any) -> str:
    """与 bridge SupplyPoolFor(kind="", provider="", name) 的名称归属一致。"""
    n = str(name or "").strip().lower()
    if "colab" in n:
        return "colab"
    if "kaggle" in n:
        return "kaggle"
    if "modelscope" in n:
        return "modelscope"
    return "resident"


def relay_colab_agents(groups: Any) -> int:
    """从 relay-status groups 计算 colab 池 relay_agents。

    逐行复刻 bridge `relayAgentsByPool`：先按 members 排序归属（截断到
    group.agents），剩余额度按 backends 的池权重分配；无 backends 名时归
    resident（与 bridge 一致，不猜成 colab）。groups 形状非法抛 ValueError。
    """
    if not isinstance(groups, list):
        raise ValueError("relay-status groups 不是列表")
    counts = {"colab": 0, "kaggle": 0, "modelscope": 0, "resident": 0}
    for group in groups:
        if not isinstance(group, dict):
            raise ValueError("relay-status group 不是对象")
        raw_agents = group.get("agents", 0)
        if isinstance(raw_agents, bool) or not isinstance(raw_agents, int):
            raise ValueError("relay-status group.agents 不是整数")
        agents = raw_agents
        if agents <= 0:
            continue
        members = group.get("members") or []
        if not isinstance(members, list):
            raise ValueError("relay-status group.members 不是列表")
        attributed = 0
        for member in sorted(str(m) for m in members if isinstance(m, str) and m):
            if attributed >= agents:
                break
            counts[_classify_supply_pool(member)] += 1
            attributed += 1
        extra = agents - attributed
        if extra <= 0:
            continue
        backends = group.get("backends") or []
        if not isinstance(backends, list):
            raise ValueError("relay-status group.backends 不是列表")
        weights: dict[str, int] = {}
        for backend in backends:
            if not isinstance(backend, str) or not backend:
                continue
            pool = _classify_supply_pool(backend)
            weights[pool] = weights.get(pool, 0) + 1
        if not weights:
            weights = {"resident": 1}
        keys = sorted(weights)
        total = sum(weights.values())
        assigned = 0
        for key in keys:
            part = extra * weights[key] // total
            counts[key] += part
            assigned += part
        i = 0
        while assigned < extra:
            counts[keys[i % len(keys)]] += 1
            assigned += 1
            i += 1
    return counts[POOL_COLAB]


def observe_provider_active(path: str | Path, *, now: float) -> tuple[int | None, str]:
    """读 provider-status/colab.json；失败/过期返回 (None, reason)。"""
    p = Path(path).expanduser()
    try:
        raw = json.loads(p.read_text())
    except FileNotFoundError:
        return None, f"provider-status 文件缺失：{p}"
    except (OSError, ValueError) as exc:
        return None, f"provider-status 不可读/非法 JSON：{p}（{type(exc).__name__}）"
    doc = ps.normalize_status_doc(raw, now=now)
    if doc is None:
        return None, f"provider-status 不符合冻结契约：{p}"
    if doc.get("provider") != "colab":
        return None, f"provider-status provider={doc.get('provider')!r} 不是 colab"
    marked = ps.mark_stale(doc, now=now)
    if marked.get("stale"):
        return None, (
            f"provider-status 过期（updated_at={doc.get('updated_at')} "
            f"age_s={marked.get('age_s')} > {ps.STALE_S}s）"
        )
    active = sum(1 for b in doc.get("backends") or [] if b.get("state") == "active")
    return active, ""


def observe_relay_agents(path: str | Path, *, now: float) -> tuple[int | None, str]:
    """读 relay-status.json 并计算 colab relay_agents；缺失/过期/坏返回 (None, reason)。"""
    p = Path(path).expanduser()
    # 复用 rotation_controller 的严格新鲜度/结构校验（None = 不可确认）。
    if rc.read_relay_backend_states(p, now=now) is None:
        return None, f"relay-status 缺失/非法/过期（>{rc.RELAY_STATUS_MAX_AGE_S:.0f}s）：{p}"
    try:
        doc = json.loads(p.read_text())
        agents = relay_colab_agents(doc.get("groups") if isinstance(doc, dict) else None)
    except (OSError, ValueError) as exc:
        return None, f"relay-status groups 不可确认：{p}（{exc}）"
    return agents, ""


def classify_sample(
    *,
    active: int | None,
    relay: int | None,
    active_threshold: int,
    relay_threshold: int,
    active_error: str = "",
    relay_error: str = "",
) -> tuple[str, str]:
    """单样本三态：任一新鲜观测低于阈值 = FAIL；否则任一未知 = UNKNOWN；全达标 = PASS。"""
    failures: list[str] = []
    if active is not None and active < active_threshold:
        failures.append(f"active={active} < {active_threshold}")
    if relay is not None and relay < relay_threshold:
        failures.append(f"relay={relay} < {relay_threshold}")
    if failures:
        return "FAIL", "；".join(failures)
    if active is None or relay is None:
        reasons = [r for r in (active_error, relay_error) if r]
        return "UNKNOWN", "；".join(reasons) or "观测不完整"
    return "PASS", ""


def sample_once(
    *,
    provider_status: str | Path,
    relay_status: str | Path,
    now: float,
    active_threshold: int,
    relay_threshold: int,
) -> dict[str, Any]:
    active, active_err = observe_provider_active(provider_status, now=now)
    relay, relay_err = observe_relay_agents(relay_status, now=now)
    state, reason = classify_sample(
        active=active,
        relay=relay,
        active_threshold=active_threshold,
        relay_threshold=relay_threshold,
        active_error=active_err,
        relay_error=relay_err,
    )
    return {
        "observed_at": round(float(now), 3),
        "observed_at_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now)),
        "active": active,
        "relay": relay,
        "active_state": "ok" if active is not None else "unknown",
        "relay_state": "ok" if relay is not None else "unknown",
        "state": state,
        "reason": reason,
    }


def replay_sample_state(row: Any, *, active_threshold: int, relay_threshold: int) -> dict[str, Any]:
    """把 replay/evidence JSONL 行归一成样本；未知/坏行保持 UNKNOWN。"""
    if not isinstance(row, dict):
        return {
            "observed_at": 0.0,
            "observed_at_iso": "",
            "active": None,
            "relay": None,
            "state": "UNKNOWN",
            "reason": "样本不是 JSON 对象",
        }
    observed = _number(row.get("observed_at"))
    active = row.get("active")
    relay = row.get("relay")
    active_i = int(active) if isinstance(active, int) and not isinstance(active, bool) else None
    relay_i = int(relay) if isinstance(relay, int) and not isinstance(relay, bool) else None
    active_err = "" if active_i is not None else "active 缺失/非整数"
    relay_err = "" if relay_i is not None else "relay 缺失/非整数"
    state, reason = classify_sample(
        active=active_i,
        relay=relay_i,
        active_threshold=active_threshold,
        relay_threshold=relay_threshold,
        active_error=active_err,
        relay_error=relay_err,
    )
    # 显式 UNKNOWN 行（例如 evidence 里来源过期）不能被整数值掩盖。
    if row.get("state") == "UNKNOWN" and state == "PASS":
        state = "UNKNOWN"
        reason = str(row.get("reason") or "样本标记为 UNKNOWN")
    return {
        "observed_at": observed if observed is not None else 0.0,
        "observed_at_iso": str(row.get("observed_at_iso") or ""),
        "active": active_i,
        "relay": relay_i,
        "state": state,
        "reason": reason,
    }


def evaluate_samples(
    samples: list[dict[str, Any]],
    *,
    window_s: float,
    max_gap_s: float,
    active_threshold: int = DEFAULT_ACTIVE_THRESHOLD,
    relay_threshold: int = DEFAULT_RELAY_THRESHOLD,
) -> dict[str, Any]:
    """按时间窗口判定：任一 FAIL => FAIL；否则需最新连续 PASS 跨度 >= window_s。"""
    if not samples:
        return {"verdict": "UNKNOWN", "reason": "无样本", "pass_streak_s": 0.0, "samples": 0}
    ordered = sorted(samples, key=lambda s: float(s.get("observed_at") or 0.0))
    fails = [s for s in ordered if s.get("state") == "FAIL"]
    if fails:
        first = fails[0]
        return {
            "verdict": "FAIL",
            "reason": (
                f"存在 {len(fails)} 个低于阈值样本；首个 {first.get('observed_at_iso') or first.get('observed_at')}："
                f"active={first.get('active')} relay={first.get('relay')}（{first.get('reason')}）"
            ),
            "pass_streak_s": 0.0,
            "samples": len(ordered),
        }
    latest = ordered[-1]
    if latest.get("state") != "PASS":
        return {
            "verdict": "UNKNOWN",
            "reason": f"最新样本不可确认：{latest.get('reason') or latest.get('state')}",
            "pass_streak_s": 0.0,
            "samples": len(ordered),
        }
    streak = [latest]
    for prev in reversed(ordered[:-1]):
        if prev.get("state") != "PASS":
            break
        cur_t = float(streak[0].get("observed_at") or 0.0)
        prev_t = float(prev.get("observed_at") or 0.0)
        gap = cur_t - prev_t
        if gap < 0 or gap > max(0.0, float(max_gap_s)):
            break
        streak.insert(0, prev)
    span = float(streak[-1].get("observed_at") or 0.0) - float(streak[0].get("observed_at") or 0.0)
    if span + 1e-9 >= float(window_s):
        return {
            "verdict": "PASS",
            "reason": (
                f"连续 {span:.1f}s 全部 active>={active_threshold} 且 "
                f"relay>={relay_threshold}（window={window_s:.1f}s）"
            ),
            "pass_streak_s": round(span, 3),
            "samples": len(ordered),
        }
    return {
        "verdict": "UNKNOWN",
        "reason": (
            f"连续达标窗口不足：{span:.1f}s < window={window_s:.1f}s"
            f"（样本 {len(streak)}，max_gap={max_gap_s:.1f}s）"
        ),
        "pass_streak_s": round(span, 3),
        "samples": len(ordered),
    }


def _print_sample(sample: dict[str, Any]) -> None:
    print(
        f"[replenish-canary] {sample.get('observed_at_iso') or sample.get('observed_at')} "
        f"active={sample.get('active')} relay={sample.get('relay')} "
        f"state={sample.get('state')} {sample.get('reason') or ''}".rstrip()
    )


def _exit_for(verdict: str) -> int:
    return {"PASS": PASS_EXIT, "FAIL": FAIL_EXIT}.get(verdict, UNKNOWN_EXIT)


def _read_replay(path: str | Path) -> tuple[list[dict[str, Any]], str]:
    rows: list[dict[str, Any]] = []
    try:
        lines = Path(path).expanduser().read_text().splitlines()
    except OSError as exc:
        return [], f"replay 文件不可读：{path}（{type(exc).__name__}）"
    for lineno, line in enumerate(lines, 1):
        text = line.strip()
        if not text:
            continue
        try:
            raw = json.loads(text)
        except ValueError as exc:
            return [], f"replay 第 {lineno} 行非法 JSON：{exc}"
        rows.append(raw if isinstance(raw, dict) else {"_bad": True})
    return rows, ""


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        description="Colab 补位部署 canary：active>=4 且 relay>=4 持续 30 分钟（0 PASS / 1 FAIL / 3 UNKNOWN）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "只读 provider-status/colab.json 与 relay-status.json；不读凭据、不写生产状态。\n"
            "可选 --evidence-out 仅在操作者显式指定时追加样本 JSONL。"
        ),
    )
    ap.add_argument("--provider-status", default="", help="provider-status/colab.json 路径")
    ap.add_argument("--relay-status", default="", help="bridge relay-status.json 路径")
    ap.add_argument("--active-threshold", type=int, default=DEFAULT_ACTIVE_THRESHOLD)
    ap.add_argument("--relay-threshold", type=int, default=DEFAULT_RELAY_THRESHOLD)
    ap.add_argument("--window", type=float, default=DEFAULT_WINDOW_S, help="持续窗口秒数（默认 1800）")
    ap.add_argument("--duration", type=float, default=0.0, help="总采样时长秒数（默认=window）")
    ap.add_argument("--interval", type=float, default=DEFAULT_INTERVAL_S, help="采样间隔秒数（默认 15）")
    ap.add_argument("--max-gap", type=float, default=DEFAULT_MAX_GAP_S, help="样本最大允许间隔秒数")
    ap.add_argument("--dry-run", action="store_true", help="只读单次采样，不等待 30 分钟（不会判 PASS）")
    ap.add_argument("--replay", default="", metavar="JSONL", help="重放样本文件判定 30 分钟窗口")
    ap.add_argument("--evidence-out", default="", help="显式追加样本 JSONL 的路径（默认不写）")
    ap.add_argument("--json", action="store_true", help="只输出最终 JSON（不打印逐样本行）")
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.window < 0 or args.interval <= 0 or args.max_gap < 0:
        print("参数非法：window/max-gap 必须 >=0，interval 必须 >0", file=sys.stderr)
        return 2
    provider_path = args.provider_status or str(default_provider_status_path())
    relay_path = args.relay_status or str(default_relay_status_path())

    if args.replay:
        raw_rows, err = _read_replay(args.replay)
        if err:
            result = {"verdict": "UNKNOWN", "reason": err, "samples": 0, "pass_streak_s": 0.0}
            print(json.dumps(result, ensure_ascii=False, sort_keys=True))
            return UNKNOWN_EXIT
        samples = [
            replay_sample_state(
                row,
                active_threshold=args.active_threshold,
                relay_threshold=args.relay_threshold,
            )
            for row in raw_rows
        ]
        result = evaluate_samples(
            samples,
            window_s=args.window,
            max_gap_s=args.max_gap,
            active_threshold=args.active_threshold,
            relay_threshold=args.relay_threshold,
        )
        if not args.json:
            for s in samples:
                _print_sample(s)
        summary = {
            "verdict": result["verdict"],
            "reason": result["reason"],
            "pass_streak_s": result["pass_streak_s"],
            "samples": result["samples"],
            "window_s": args.window,
            "max_gap_s": args.max_gap,
            "active_threshold": args.active_threshold,
            "relay_threshold": args.relay_threshold,
            "mode": "replay",
            "replay": str(args.replay),
        }
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        return _exit_for(result["verdict"])

    window_s = float(args.window)
    duration_s = float(args.duration) if args.duration > 0 else window_s
    if args.dry_run:
        duration_s = 0.0
        sample = sample_once(
            provider_status=provider_path,
            relay_status=relay_path,
            now=time.time(),
            active_threshold=args.active_threshold,
            relay_threshold=args.relay_threshold,
        )
        if not args.json:
            _print_sample(sample)
        result = evaluate_samples(
            [sample],
            window_s=window_s,
            max_gap_s=args.max_gap,
            active_threshold=args.active_threshold,
            relay_threshold=args.relay_threshold,
        )
        # 单样本永远不能证明 30min 持续；dry-run 只用于确认现网观测可读。
        summary = {
            **result,
            "window_s": window_s,
            "max_gap_s": args.max_gap,
            "active_threshold": args.active_threshold,
            "relay_threshold": args.relay_threshold,
            "mode": "dry-run",
            "provider_status": provider_path,
            "relay_status": relay_path,
            "latest": sample,
        }
        if result["verdict"] == "PASS":
            summary["verdict"] = "UNKNOWN"
            summary["reason"] = "dry-run 仅单样本，不能证明 30 分钟持续"
            print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
            return UNKNOWN_EXIT
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
        return _exit_for(summary["verdict"])

    evidence_path = Path(args.evidence_out).expanduser() if args.evidence_out else None
    samples: list[dict[str, Any]] = []
    start = time.monotonic()
    deadline = start + max(0.0, duration_s)
    while True:
        now = time.time()
        sample = sample_once(
            provider_status=provider_path,
            relay_status=relay_path,
            now=now,
            active_threshold=args.active_threshold,
            relay_threshold=args.relay_threshold,
        )
        samples.append(sample)
        if not args.json:
            _print_sample(sample)
        if evidence_path is not None:
            evidence_path.parent.mkdir(parents=True, exist_ok=True)
            with evidence_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(sample, ensure_ascii=False, sort_keys=True) + "\n")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(max(0.01, min(float(args.interval), remaining)))

    result = evaluate_samples(
        samples,
        window_s=window_s,
        max_gap_s=args.max_gap,
        active_threshold=args.active_threshold,
        relay_threshold=args.relay_threshold,
    )
    summary = {
        "verdict": result["verdict"],
        "reason": result["reason"],
        "pass_streak_s": result["pass_streak_s"],
        "samples": result["samples"],
        "window_s": window_s,
        "duration_s": duration_s,
        "interval_s": args.interval,
        "max_gap_s": args.max_gap,
        "active_threshold": args.active_threshold,
        "relay_threshold": args.relay_threshold,
        "mode": "live",
        "provider_status": provider_path,
        "relay_status": relay_path,
        "evidence_out": str(evidence_path) if evidence_path else "",
        "latest": samples[-1],
    }
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    return _exit_for(result["verdict"])


if __name__ == "__main__":
    raise SystemExit(main())
