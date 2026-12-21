#!/usr/bin/env python3
"""P0 验收：colab 可供台数变薄 / STARTING 不注册（2026-12-21）。

判定口径（先失败，UNKNOWN 不洗白）：

* FAIL：relay colab agents < 4（任一次观测即破坏 min_serving；多次样本跨越
  ``--persist-window`` 仍 < 4 时标注 sustained）；
* FAIL：``status=starting`` 的租约超过 ``--bringup-grace`` 仍未在 relay
  agents 中出现（starting 不注册）；
* UNKNOWN：relay 证据缺失/过期/不可解析、colab 连接状态为 None、没有租约
  状态因而无法排除 starting 不注册；
* PASS：只有 relay colab >= 4 且没有卡住的 starting 才成立。

用法::

    # 真 relay-status.json（bridge relay 每 5s 刷新）
    python3 tests/acceptance_supply_thin_20261221.py \
        --relay-status ~/.local/state/bridge/relay-status.json \
        --leases ~/.config/bridge/colab-lease.json

    # keeper 汇总快照（只有台数时）
    python3 tests/acceptance_supply_thin_20261221.py \
        --relay-summary '{"colab":3,"kaggle":3,"resident":1}' --label 'keeper 18:06'

    # 部署缺口：目标部署 revision 是否含 7496 修复
    python3 tests/acceptance_supply_thin_20261221.py \
        --repo /work/colab-lab --deployed-rev 9af8612

退出码：0=PASS，1=FAIL，2=UNKNOWN。
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "harness"))

from rotation_controller import read_relay_target_evidence  # noqa: E402

PASS, FAIL, UNKNOWN = "PASS", "FAIL", "UNKNOWN"
EXIT = {PASS: 0, FAIL: 1, UNKNOWN: 2}
COLAB_FLOOR = 4
BRINGUP_GRACE_S = 120.0
PERSIST_WINDOW_S = 1800.0
#: 7496（replenish 错峰修复）的代码提交；只在 beta 上，main 没有。
REPLENISH_FIX_COMMIT = "c8dfd4b11b9823bb6c591beb2b363fd9891fa249"


def _load_json(path: str | Path | None) -> Any:
    if not path:
        return None
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def _parse_inline_or_file(text: str | None) -> Any:
    if not text:
        return None
    candidate = Path(text)
    if candidate.is_file():
        return _load_json(candidate)
    try:
        return json.loads(text)
    except ValueError:
        return None


def _lease_rows(doc: Any) -> list[dict[str, Any]] | None:
    if isinstance(doc, list):
        rows = doc
    elif isinstance(doc, dict) and isinstance(doc.get("leases"), list):
        rows = doc["leases"]
    else:
        return None
    return [row for row in rows if isinstance(row, dict)]


def _age_s(row: dict[str, Any], now: float) -> float | None:
    ref = row.get("started")
    if ref is None:
        ref = row.get("created")
    if isinstance(ref, bool):
        return None
    if isinstance(ref, (int, float)):
        return now - float(ref)
    if isinstance(ref, str) and ref:
        try:
            from datetime import datetime

            return now - datetime.fromisoformat(ref.replace("Z", "+00:00")).timestamp()
        except ValueError:
            return None
    return None


def _backend(row: dict[str, Any]) -> str:
    for key in ("name", "backend"):
        value = row.get(key)
        if isinstance(value, str) and value:
            return value
    return ""


def check_relay(evidence: dict[str, dict[str, Any]] | None) -> tuple[str, str]:
    if evidence is None:
        return UNKNOWN, "relay 证据缺失/过期/不可解析，不能判台数"
    colab = {name: row for name, row in evidence.items() if name.startswith("colab")}
    unknown = sorted(name for name, row in colab.items() if row.get("connected") is None)
    connected = sorted(name for name, row in colab.items() if row.get("connected") is True)
    if unknown:
        return UNKNOWN, f"colab 连接状态不可确认: {unknown}（connected=None）"
    if len(connected) < COLAB_FLOOR:
        return FAIL, f"relay colab agents={len(connected)} < {COLAB_FLOOR}: {connected}"
    return PASS, f"relay colab agents={len(connected)} >= {COLAB_FLOOR}: {connected}"


def check_starting(
    leases: list[dict[str, Any]] | None,
    evidence: dict[str, dict[str, Any]] | None,
    now: float,
    grace_s: float,
) -> tuple[str, str]:
    if leases is None:
        return UNKNOWN, "没有租约状态，无法排除 starting 不注册"
    starting = [
        row for row in leases if str(row.get("status") or "").lower() == "starting"
    ]
    if not starting:
        return PASS, "没有 starting 租约"
    if evidence is None:
        return UNKNOWN, f"有 {len(starting)} 条 starting，但 relay 证据不可确认"
    stuck: list[str] = []
    pending: list[str] = []
    for row in starting:
        backend = _backend(row)
        age = _age_s(row, now)
        if age is None or not backend:
            return UNKNOWN, f"starting 租约字段不全（backend={backend!r}, age={age!r}）"
        if age <= grace_s:
            pending.append(f"{backend}({age:.0f}s)")
            continue
        state = evidence.get(backend)
        if state is None or state.get("connected") is not True:
            stuck.append(f"{backend}({age:.0f}s, connected={None if state is None else state.get('connected')})")
    if stuck:
        return FAIL, f"starting 超过 {grace_s:.0f}s 仍未注册: {stuck}"
    if pending:
        return PASS, f"starting 仍在 grace 内: {pending}"
    return PASS, "starting 均已注册"


def check_persistence(samples: list[float], window_s: float) -> tuple[str, str]:
    below = [value for value in samples if value < COLAB_FLOOR]
    if not below:
        return PASS, f"所有样本 >= {COLAB_FLOOR}"
    if len(samples) >= 2 and len(below) == len(samples) and window_s >= PERSIST_WINDOW_S:
        return FAIL, f"colab<{COLAB_FLOOR} 持续窗口 {window_s:.0f}s >= {PERSIST_WINDOW_S:.0f}s"
    return FAIL, f"colab<{COLAB_FLOOR} 已发生（持续跨度 {window_s:.0f}s；持续=UNKNOWN 但已违约）"


def check_deploy(repo: str | None, rev: str | None) -> tuple[str, str]:
    if not rev:
        return UNKNOWN, "未提供部署 revision（不能把“已合 beta”当“已部署”）"
    if not repo:
        return UNKNOWN, "未提供仓库路径，无法核对部署 revision"
    import subprocess

    try:
        head = subprocess.run(
            ["git", "-C", repo, "rev-parse", rev],
            capture_output=True, text=True, timeout=20, check=False,
        )
        if head.returncode != 0:
            return UNKNOWN, f"revision 不可解析: {rev}"
        contains = subprocess.run(
            ["git", "-C", repo, "merge-base", "--is-ancestor", REPLENISH_FIX_COMMIT, head.stdout.strip()],
            capture_output=True, text=True, timeout=20, check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        return UNKNOWN, f"git 核查失败: {exc}"
    if contains.returncode == 0:
        return PASS, f"{rev} 含 7496 修复 {REPLENISH_FIX_COMMIT[:7]}"
    if contains.returncode == 1:
        return FAIL, f"{rev} 不含 7496 修复 {REPLENISH_FIX_COMMIT[:7]}（部署缺口）"
    return UNKNOWN, f"git merge-base rc={contains.returncode}"


def _write_relay(path: Path, agents: dict[str, bool | None], now: float) -> None:
    states = []
    for name, connected in agents.items():
        entry: dict[str, Any] = {"name": name, "addr": "127.0.0.1:19002", "listen": connected is not False}
        states.append(entry)
    group: dict[str, Any] = {"backend_states": states}
    if any(connected is True for connected in agents.values()):
        group["agents"] = [
            {"backend": name} for name, connected in agents.items() if connected is True
        ]
    elif any(connected is False for connected in agents.values()):
        # 明确有 agent 列表但不含这些 backend → connected=False。
        group["agents"] = [{"backend": "__none__"}]
    doc = {"updated": now, "groups": [group]}
    path.write_text(json.dumps(doc), encoding="utf-8")


def self_test() -> int:
    now = time.time()
    failures: list[str] = []
    with tempfile.TemporaryDirectory(prefix="accept-supply-") as tmp:
        good = Path(tmp) / "good.json"
        _write_relay(good, {"colab-a": True, "colab-b": True, "colab-c": True, "colab-d": True}, now)
        thin = Path(tmp) / "thin.json"
        _write_relay(thin, {"colab-a": True, "colab-b": True, "colab-c": True}, now)

        cases: list[tuple[str, int, tuple[str, str]]] = [
            ("thin-c3", 1, check_relay(read_relay_target_evidence(thin, now=now))),
            ("registered-starting", 0, check_starting(
                [{"status": "starting", "name": "colab-b", "started": now - 600}],
                read_relay_target_evidence(good, now=now), now, BRINGUP_GRACE_S)),
            ("unregistered-starting", 1, check_starting(
                [{"status": "starting", "name": "colab-e", "started": now - 600}],
                read_relay_target_evidence(good, now=now), now, BRINGUP_GRACE_S)),
            ("no-lease-state", 2, check_starting(
                None, read_relay_target_evidence(good, now=now), now, BRINGUP_GRACE_S)),
            ("missing-relay", 2, check_relay(None)),
            ("connected-none", 2, check_relay(
                {"colab-a": {"connected": None}, "colab-b": {"connected": True}})),
            ("c3-persistent", 1, check_persistence([3, 3, 3], PERSIST_WINDOW_S)),
        ]
        for name, want, (verdict, detail) in cases:
            got = EXIT[verdict]
            status = "ok" if got == want else "FAIL"
            if got != want:
                failures.append(f"{name}: want rc={want} got rc={got} ({verdict}: {detail})")
            print(f"self-test {name}: {status} rc={got} verdict={verdict} {detail}")
    if failures:
        print("SELF_TEST_FAIL: " + "; ".join(failures))
        return 1
    print("SELF_TEST_OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--relay-status", help="bridge relay-status.json 路径")
    parser.add_argument("--relay-summary", help='台数汇总 JSON，例如 {"colab":3,"kaggle":3,"resident":1}')
    parser.add_argument("--leases", help="租约 JSON（列表或 {leases:[...]}）路径/内联")
    parser.add_argument("--repo", help="本地 git 仓库（核对部署 revision）")
    parser.add_argument("--deployed-rev", help="线上实际部署的 revision")
    parser.add_argument("--label", default="", help="快照标签，只进输出")
    parser.add_argument("--now", type=float, default=None, help="评估时刻（epoch，默认当前时间）")
    parser.add_argument("--bringup-grace", type=float, default=BRINGUP_GRACE_S)
    parser.add_argument("--persist-window", type=float, default=PERSIST_WINDOW_S)
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args(argv)

    if args.self_test:
        return self_test()

    now = float(args.now if args.now is not None else time.time())
    results: list[tuple[str, str, str]] = []

    evidence = None
    if args.relay_status:
        evidence = read_relay_target_evidence(args.relay_status, now=now)
    elif args.relay_summary:
        summary = _parse_inline_or_file(args.relay_summary)
        if isinstance(summary, dict) and isinstance(summary.get("colab"), int):
            count = int(summary["colab"])
            verdict, detail = check_persistence([float(count)], 0.0)
            results.append(("relay-summary", verdict, detail))
        else:
            results.append(("relay-summary", UNKNOWN, "汇总 JSON 不可解析或缺 colab 台数"))
    if args.relay_status:
        results.append(("relay", *check_relay(evidence)))
    if args.leases:
        results.append(("starting", *check_starting(
            _lease_rows(_parse_inline_or_file(args.leases)),
            evidence, now, args.bringup_grace)))
    else:
        results.append(("starting", *check_starting(None, evidence, now, args.bringup_grace)))
    if args.deployed_rev:
        results.append(("deploy", *check_deploy(args.repo, args.deployed_rev)))

    if not results:
        results.append(("inputs", UNKNOWN, "没有提供任何可判定的输入"))
    if args.label:
        print(f"label: {args.label}")
    for name, verdict, detail in results:
        print(f"CHECK {name:<13} {verdict:<7} {detail}")
    order = {FAIL: 0, UNKNOWN: 1, PASS: 2}
    overall = min((verdict for _, verdict, _ in results), key=lambda v: order[v])
    print(f"OVERALL {overall}")
    return EXIT[overall]


if __name__ == "__main__":
    raise SystemExit(main())
