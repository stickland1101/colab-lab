#!/usr/bin/env python3
"""Smoke: verify7 在 verify6 合入 beta 之后，用**真 CLI 入口**复核三条关键路径。

与 verify6 的差别：verify6 直接调 ``KaggleLeaseController.reconcile``；本脚本
走 ``python3 -m harness kaggle-lease ... tick`` 与
``python3 -m harness kaggle-autostart ...`` 两个真实入口（仅 kaggle 可执行为桩）：

A. 0→1：pending successor 的 ``successor_next_at`` 在未来且 ``successor_attempts=0``
   时，首台补池不被挡。
B. push 失败退避：同一 tick 只 push 一次，写回 ``successor_attempts`` /
   ``successor_next_at``；退避窗口内再 tick 不 push、不扣 starts 预算。
C. autostart 真启动：CLI 拉起控制器子进程，``/proc/<pid>/cmdline`` 里
   ``--lease-file`` / ``--state-dir`` 与看门狗传入值一致；随后回收子进程组。
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
H = 3600

FAKE_CLI = r'''#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

argv = sys.argv[1:]
record = Path(os.environ["SMOKE_CLI_RECORD"])
mode_path = Path(os.environ["SMOKE_CLI_MODE"])
mode = mode_path.read_text().strip() if mode_path.exists() else "ok"
with record.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"argv": argv, "mode": mode}) + "\n")

if argv[:2] == ["kernels", "push"]:
    workdir = Path(argv[3])
    doc = json.loads((workdir / "kernel-metadata.json").read_text())
    if mode == "fail":
        print("SMOKE forced push rejection", file=sys.stderr)
        raise SystemExit(9)
    print("SMOKE stub accepted " + doc["id"])
    raise SystemExit(0)
if argv[:2] == ["kernels", "delete"]:
    print("SMOKE stub deleted")
    raise SystemExit(0)
if argv[:2] == ["kernels", "status"]:
    print("queued")
    raise SystemExit(0)
if argv[:2] == ["datasets", "status"]:
    print("ready")
    raise SystemExit(0)
if argv[:2] == ["datasets", "files"]:
    print("bridge-claim.json")
    raise SystemExit(0)
raise SystemExit(2)
'''


def _pushes(record: Path) -> int:
    if not record.exists():
        return 0
    rows = [json.loads(line) for line in record.read_text().splitlines()]
    return sum(1 for row in rows if row["argv"][:2] == ["kernels", "push"])


def _budget_used(path: Path, slug: str) -> int:
    try:
        doc = json.loads(path.read_text())
    except (OSError, ValueError):
        return 0
    return int((doc.get("accounts") or {}).get(slug) or 0)


def _tick(env: dict[str, str], accounts: Path, lease: Path, state: Path) -> tuple[int, dict]:
    cmd = [
        sys.executable,
        "-m",
        "harness",
        "kaggle-lease",
        "--config",
        str(accounts),
        "--lease-file",
        str(lease),
        "--state-dir",
        str(state),
        "--nonce-channel",
        "env",
        "tick",
    ]
    proc = subprocess.run(
        cmd, cwd=str(ROOT), env=env, text=True, capture_output=True, timeout=240
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr[-4000:])
        raise SystemExit(f"tick rc={proc.returncode}")
    return proc.returncode, json.loads(proc.stdout)


def _retire_for_successor(lease_id: str, state_file: Path, *, future_next_at: int) -> None:
    doc = json.loads(state_file.read_text())
    rec = doc["leases"][lease_id]
    rec.update(
        {
            "status": "lost",
            "lost_reason": "session_max",
            "successor_needed": True,
            "successor_attempts": 0,
            "successor_next_at": int(future_next_at),
        }
    )
    state_file.write_text(json.dumps(doc))


def _autostart_real_spawn(
    tmp: Path, env: dict[str, str], accounts: Path
) -> dict[str, object]:
    watch = tmp / "auto"
    watch.mkdir(parents=True, exist_ok=True)
    lease = watch / "kaggle-lease.json"
    lease.write_text(json.dumps({"version": 1, "updated": int(time.time() - 1200), "leases": []}))
    old = time.time() - 1200
    os.utime(lease, (old, old))
    state = watch / "state"
    proc_root = watch / "empty-proc"
    proc_root.mkdir()
    cmd = [
        sys.executable,
        "-m",
        "harness",
        "kaggle-autostart",
        "--lease-file",
        str(lease),
        "--state-dir",
        str(state),
        "--root",
        str(ROOT),
        "--accounts-file",
        str(accounts),
        "--proc-root",
        str(proc_root),
        "--json",
    ]
    proc = subprocess.run(
        cmd, cwd=str(ROOT), env=env, text=True, capture_output=True, timeout=120
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stderr[-4000:])
        raise SystemExit(f"autostart rc={proc.returncode}")
    result = json.loads(proc.stdout.strip().splitlines()[-1])
    pid = int(result.get("spawned_pid") or 0)
    if result.get("action") != "launched" or pid <= 0:
        raise SystemExit(f"autostart did not launch: {result}")
    try:
        argv = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
        argv = [a.decode() for a in argv if a]
        lease_arg = argv[argv.index("--lease-file") + 1]
        state_arg = argv[argv.index("--state-dir") + 1]
        assert lease_arg == str(lease), (lease_arg, str(lease))
        assert state_arg == str(state), (state_arg, str(state))
    finally:
        try:
            os.killpg(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.time() + 10
        while time.time() < deadline and Path(f"/proc/{pid}").exists():
            time.sleep(0.1)
        if Path(f"/proc/{pid}").exists():
            try:
                os.killpg(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
    return {
        "action": result.get("action"),
        "lease_arg_passed": True,
        "state_arg_passed": True,
        "child_reaped": not Path(f"/proc/{pid}").exists(),
    }


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="kaggle-verify7-") as raw:
        tmp = Path(raw)
        state = tmp / "state"
        state.mkdir()
        lease = tmp / "kaggle-lease.json"
        record = tmp / "cli-record.jsonl"
        mode = tmp / "cli-mode"
        mode.write_text("ok")
        fakebin = tmp / "bin"
        fakebin.mkdir()
        fake = fakebin / "kaggle"
        fake.write_text(FAKE_CLI)
        fake.chmod(0o755)
        token = tmp / "token-smoke"
        token.write_text("smoke-user:smoke-key-not-real\n")
        token.chmod(0o600)
        accounts = tmp / "kaggle-accounts.json"
        accounts.write_text(
            json.dumps(
                {
                    "version": 1,
                    "max_starts_per_day": 10,
                    "lease": {},
                    "accounts": [
                        {
                            "slug": "balsercamps",
                            "username": "smoke-user",
                            "token_file": str(token),
                            "enabled": True,
                            "max_starts_per_day": 10,
                            "max_concurrent": 1,
                        }
                    ],
                }
            )
        )
        env = os.environ.copy()
        env["PATH"] = str(fakebin) + os.pathsep + env.get("PATH", "")
        env["SMOKE_CLI_RECORD"] = str(record)
        env["SMOKE_CLI_MODE"] = str(mode)
        env["SURVIVAL_LOG_PATH"] = str(tmp / "survival.jsonl")
        env["COLAB_LAB_SENTINEL_STATE"] = str(tmp / "sentinel.json")
        env["COLAB_LAB_STATE"] = str(state)
        state_file = state / "kaggle-lease-state.json"
        budget_file = state / "kaggle-lease-budget.json"

        # 先造一台 live。
        _, snap0 = _tick(env, accounts, lease, state)
        assert snap0["started"] == 1 and _pushes(record) == 1, snap0
        live_id = json.loads(state_file.read_text())["leases"].keys()
        live_id = next(iter(live_id))

        # A. 0→1 不被 attempts=0 的 successor_next_at 挡住。
        _retire_for_successor(live_id, state_file, future_next_at=int(time.time() + H))
        pushes0 = _pushes(record)
        _, snap_a = _tick(env, accounts, lease, state)
        assert snap_a["started"] == 1, snap_a
        assert _pushes(record) == pushes0 + 1, "0→1 同 tick 只 push 一次"
        leases = json.loads(state_file.read_text())["leases"]
        live_a = [r for r in leases.values() if r.get("status") in ("starting", "active", "queued")]
        assert len(live_a) == 1, live_a

        # B. push 失败后退避：同 tick 一次、窗口内不 push 不扣预算。
        _retire_for_successor(live_a[0]["id"], state_file, future_next_at=0)
        mode.write_text("fail")
        used0 = _budget_used(budget_file, "balsercamps")
        pushes1 = _pushes(record)
        _, snap_b = _tick(env, accounts, lease, state)
        dead = json.loads(state_file.read_text())["leases"][live_a[0]["id"]]
        attempts = int(dead.get("successor_attempts") or 0)
        backoff = int(dead.get("successor_backoff_s") or 0)
        next_at = int(dead.get("successor_next_at") or 0)
        assert snap_b["started"] == 0, snap_b
        assert attempts == 1 and backoff > 0, dead
        assert next_at >= int(time.time()) + backoff - 5, dead
        assert _pushes(record) == pushes1 + 1, "失败 tick 只 push 一次"
        assert _budget_used(budget_file, "balsercamps") == used0 + 1
        used1 = _budget_used(budget_file, "balsercamps")
        _, snap_b2 = _tick(env, accounts, lease, state)
        assert snap_b2["started"] == 0, snap_b2
        assert _pushes(record) == pushes1 + 1, "退避窗口内不得再 push"
        assert _budget_used(budget_file, "balsercamps") == used1
        assert (
            int(json.loads(state_file.read_text())["leases"][live_a[0]["id"]]["successor_attempts"])
            == 1
        )

        # C. autostart 真启动控制器，lease/state 参数原样到手。
        auto = _autostart_real_spawn(tmp, env, accounts)

        print(
            "KAGGLE_VERIFY7 "
            f"cli_round_rc=0 cold_start_started={snap_a['started']} "
            f"push_fail_attempts={attempts} backoff_s={backoff} "
            f"same_tick_pushes=1 window_pushes=0 "
            f"autostart_action={auto['action']} lease_arg_passed={auto['lease_arg_passed']} "
            f"state_arg_passed={auto['state_arg_passed']} child_reaped={auto['child_reaped']}"
        )
        print("SMOKE RC=0")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
