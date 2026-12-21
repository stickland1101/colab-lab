#!/usr/bin/env python3
"""部署后验收：relay 的 colab 执行端数 < 4 是否**持续** 30 分钟。

判定（与任务口径一致，不估算槽位帽）::

    FAIL  = 连续 >= --duration-s（默认 1800s）采到 colab agents < --min-colab（默认 4）
    PASS  = 有足够数据且不存在这样的连续区间
    UNKNOWN = 数据不足/源不可读（绝不把 UNKNOWN 当 PASS）

数据源（只读）三选一：

* ``--agents-url URL``：生产 relay 的 ``/v1/agents``，例如
  ``http://127.0.0.1:18881/v1/agents``；
* ``--agents-file PATH``：一份 ``/v1/agents`` JSON（离线回放/尾证）；
* ``--samples PATH``：JSONL，每行 ``{"ts": <秒或毫秒>, "agents": [names...]}``
  或 ``{"ts": ..., "by_pool": {"colab": 2, ...}}`` 或 ``{"ts": ..., "colab": 2}``，
  用于没有生产访问时证明脚本“先失败、后通过”。

live 模式每 ``--interval-s`` 读一次，观察 ``--watch-s``（默认 = duration）后判定。
samples 模式一次读完，按时间戳算最长连续低于下限的区间；相邻样本间隔超过
``--max-gap-s``（默认 max(2×中位间隔, 150s)）就断开，不把“没采到”当成“持续低”。

用法::

    # 生产（部署后跑，只读）
    python3 scripts/accept_relay_supply_20261221.py \
        --agents-url http://127.0.0.1:18881/v1/agents

    # 离线：先失败（colab=2 持续 30min）
    python3 scripts/accept_relay_supply_20261221.py --samples /tmp/colab2.jsonl

    # 离线：通过（colab=4）
    python3 scripts/accept_relay_supply_20261221.py --samples /tmp/colab4.jsonl

退出码：0=PASS，1=FAIL，3=UNKNOWN。
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

MAX_JSON_BYTES = 16 * 1024 * 1024
DEFAULT_MIN_COLAB = 4
DEFAULT_DURATION_S = 1800.0


def _ts_seconds(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    if out <= 0:
        return None
    return out / 1000.0 if out > 1e11 else out


def _pool_of(name: str) -> str:
    text = str(name or "").strip().lower()
    for pool in ("colab", "kaggle", "modelscope", "device", "local"):
        if text == pool or text.startswith(pool + "-"):
            return pool
    return "other"


def _get_json(url: str, timeout: float) -> Any:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:  # noqa: S310 - 只读
            raw = resp.read(MAX_JSON_BYTES + 1)
        if len(raw) > MAX_JSON_BYTES:
            return None
        return json.loads(raw.decode("utf-8", "replace"))
    except (OSError, ValueError, urllib.error.URLError):
        return None


def _read_json(path: str) -> Any:
    try:
        p = Path(path).expanduser()
        if not p.is_file() or p.stat().st_size > MAX_JSON_BYTES:
            return None
        with open(p, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def _agent_names(doc: Any) -> list[str] | None:
    raw = doc.get("agents") if isinstance(doc, dict) else doc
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


def snapshot_colab(doc: Any) -> int | None:
    """一份 /v1/agents 文档 → colab agent 数；读不到返回 None。"""
    names = _agent_names(doc)
    if names is not None:
        return sum(1 for n in names if _pool_of(n) == "colab")
    if isinstance(doc, dict):
        by_pool = doc.get("by_pool")
        if isinstance(by_pool, dict):
            value = by_pool.get("colab")
            if isinstance(value, int) and not isinstance(value, bool):
                return value
        value = doc.get("colab")
        if isinstance(value, int) and not isinstance(value, bool):
            return value
    return None


def _sample_from_line(line: str, index: int, fallback_dt: float) -> tuple[float, int] | None:
    try:
        row = json.loads(line)
    except ValueError:
        return None
    if not isinstance(row, dict):
        return None
    ts = _ts_seconds(row.get("ts"))
    if ts is None:
        ts = index * fallback_dt
    colab = snapshot_colab(row)
    if colab is None:
        agents = row.get("agents")
        if isinstance(agents, list):
            colab = sum(1 for n in agents if _pool_of(str(n)) == "colab")
        else:
            return None
    return ts, colab


def read_samples(path: str, *, fallback_dt: float) -> list[tuple[float, int]]:
    out: list[tuple[float, int]] = []
    p = Path(path).expanduser()
    try:
        with open(p, encoding="utf-8") as fh:
            for index, line in enumerate(fh):
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                got = _sample_from_line(line, index, fallback_dt)
                if got is not None:
                    out.append(got)
    except OSError:
        return []
    out.sort(key=lambda x: x[0])
    return out


def resolve_max_gap(
    samples: list[tuple[float, int]], max_gap_s: float | None
) -> float:
    if max_gap_s is not None:
        return float(max_gap_s)
    gaps = [b[0] - a[0] for a, b in zip(samples, samples[1:]) if b[0] > a[0]]
    median = statistics.median(gaps) if gaps else 60.0
    return max(2.0 * median, 150.0)


def longest_below(
    samples: list[tuple[float, int]],
    *,
    min_colab: int,
    max_gap_s: float,
) -> tuple[float, bool]:
    """最长连续 colab<min 的时长（秒）与是否出现采样断档。

    断档（相邻样本间隔 > max_gap_s）时重置连续区间：没采到的时间不能算
    “持续低”，也不能算“持续正常”。
    """
    if len(samples) < 2:
        return 0.0, False
    longest = 0.0
    run_start: float | None = None
    prev_ts: float | None = None
    gap_seen = False
    for ts, colab in samples:
        if prev_ts is not None and ts - prev_ts > max_gap_s:
            run_start = None
            gap_seen = True
        prev_ts = ts
        if colab < min_colab:
            if run_start is None:
                run_start = ts
            longest = max(longest, ts - run_start)
        else:
            run_start = None
    return longest, gap_seen


def collect_live(
    *,
    url: str | None,
    path: str | None,
    interval_s: float,
    watch_s: float,
    timeout: float,
) -> list[tuple[float, int]]:
    samples: list[tuple[float, int]] = []
    start = time.time()
    while True:
        doc = _get_json(url, timeout) if url else _read_json(path or "")
        ts = time.time()
        colab = snapshot_colab(doc)
        if colab is not None:
            samples.append((ts, colab))
        if ts - start >= watch_s:
            break
        time.sleep(max(1.0, min(interval_s, watch_s - (ts - start))))
    return samples


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="relay colab<4 持续 30min 部署后验收（只读）")
    src = p.add_mutually_exclusive_group(required=True)
    src.add_argument("--agents-url", help="生产 /v1/agents URL")
    src.add_argument("--agents-file", help="一份 /v1/agents JSON")
    src.add_argument("--samples", help="JSONL 样本（ts + agents/by_pool/colab）")
    p.add_argument("--min-colab", type=int, default=DEFAULT_MIN_COLAB)
    p.add_argument("--duration-s", type=float, default=DEFAULT_DURATION_S)
    p.add_argument("--interval-s", type=float, default=60.0)
    p.add_argument("--watch-s", type=float, default=None, help="live 观察时长（默认=duration）")
    p.add_argument("--max-gap-s", type=float, default=None)
    p.add_argument("--timeout", type=float, default=3.0)
    p.add_argument("--json", action="store_true")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    duration = max(0.0, float(args.duration_s))
    min_colab = max(0, int(args.min_colab))
    if args.samples:
        samples = read_samples(args.samples, fallback_dt=max(1.0, float(args.interval_s)))
        mode = f"samples:{args.samples}"
    else:
        watch = duration if args.watch_s is None else max(0.0, float(args.watch_s))
        samples = collect_live(
            url=args.agents_url,
            path=args.agents_file,
            interval_s=max(1.0, float(args.interval_s)),
            watch_s=watch,
            timeout=float(args.timeout),
        )
        mode = f"live:{args.agents_url or args.agents_file}"
    max_gap = resolve_max_gap(samples, args.max_gap_s)
    below, gap_seen = longest_below(
        samples, min_colab=min_colab, max_gap_s=max_gap
    )
    span = (samples[-1][0] - samples[0][0]) if len(samples) >= 2 else 0.0
    if len(samples) < 2 or span <= 0:
        verdict, rc = "UNKNOWN", 3
    elif below + 1e-9 >= duration:
        verdict, rc = "FAIL", 1
    elif gap_seen:
        # 有断档且未达 FAIL：缺测区间里可能藏着 30min 低供给，不能判 PASS。
        verdict, rc = "UNKNOWN", 3
    else:
        verdict, rc = "PASS", 0
    doc = {
        "mode": mode,
        "samples": len(samples),
        "span_s": round(span, 1),
        "min_colab": min_colab,
        "duration_s": duration,
        "longest_below_s": round(below, 1),
        "max_gap_s": round(max_gap, 1),
        "gap_seen": gap_seen,
        "verdict": verdict,
        "rc": rc,
        "first": samples[0] if samples else None,
        "last": samples[-1] if samples else None,
    }
    if args.json:
        print(json.dumps(doc, ensure_ascii=False, sort_keys=True))
    else:
        print(
            f"RELAY_SUPPLY_ACCEPT mode={mode} samples={doc['samples']} "
            f"span_s={doc['span_s']} min_colab={min_colab} duration_s={duration:.0f} "
            f"longest_below_s={doc['longest_below_s']} verdict={verdict} rc={rc}"
        )
    return rc


if __name__ == "__main__":
    sys.exit(main())
