#!/usr/bin/env python3
"""Smoke: verify6 三条关键路径（真控制器 + 真 CLI 子进程；仅 kaggle 桩）。

A. 0→1：pending successor 的 ``successor_next_at`` 在未来（attempts=0，相位门
   等待）时，不得挡住首台补池。
B. push 失败退避：真 push 失败后 ``successor_attempts`` +1、``successor_next_at``
   进入退避窗口；同一 tick 和窗口内都不再重复 push / 扣 starts 预算（0→1 例外
   不能把刚写回的退避吃掉）。
C. autostart：``run_once`` 拉起控制器时把自定义 ``--lease-file``/``--state-dir``
   原样传给子进程，看门狗与控制器盯同一份文件。
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import kaggle_autostart as ka  # noqa: E402
import kaggle_lease as kl  # noqa: E402

T0 = 1_800_000_000.0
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
raise SystemExit(2)
'''


class _Issuer:
    def issue(self, backend: str = "kaggle", ttl: int = 600) -> str:
        return "s" * 32


def _account(tmp: Path) -> kl.KaggleAccount:
    token = tmp / "token-smoke"
    token.write_text("smoke-user:smoke-key-not-real\n")
    token.chmod(0o600)
    return kl.KaggleAccount(
        slug="balsercamps",
        username="smoke-user",
        token_file=str(token),
        enabled=True,
        max_starts_per_day=10,
        max_concurrent=1,
    )


def _controller(tmp: Path, fake_cli: Path) -> kl.KaggleLeaseController:
    cfg = kl.KaggleLeaseConfig(
        state_file=str(tmp / "lease.json"),
        state_dir=str(tmp / "state"),
        nonce_channel="env",
        claim_url="http://127.0.0.1:1/v1/executor/claim",
        claim_backend="kaggle",
        claim_ttl_s=60,
        dataset_settle_s=0.0,
        bootstrap_path=str(ROOT / "kaggle" / "bootstrap.py"),
        max_starts_per_day=10,
        session_max_s=12 * H,
        drain_at_s=11 * H,
        drain_grace_s=300,
    )
    return kl.KaggleLeaseController(
        cfg,
        [_account(tmp)],
        api=kl.CliKaggleApi(bin=str(fake_cli)),
        store=kl.LeaseStore(tmp / "state.json"),
        budget=kl.StartBudget(tmp / "budget.json", 10),
        claimer=_Issuer(),
        channel=kl.KernelNonceChannel("env"),
        builder=kl.KernelBuilder(cfg.bootstrap_path, root=tmp / "kernels"),
        now=lambda: T0,
        sleep=lambda _s: None,
    )


def _capture(fn):
    buf = io.StringIO()
    with contextlib.redirect_stderr(buf):
        value = fn()
    return value, buf.getvalue()


def _pushes(record: Path) -> int:
    if not record.exists():
        return 0
    rows = [json.loads(line) for line in record.read_text().splitlines()]
    return sum(1 for row in rows if row["argv"][:2] == ["kernels", "push"])


def _autostart(tmp: Path) -> dict:
    lease = tmp / "watch" / "kaggle-lease.json"
    lease.parent.mkdir(parents=True)
    lease.write_text(json.dumps({"version": 1, "updated": int(T0 - 1200), "leases": []}))
    os.utime(lease, (T0 - 1200, T0 - 1200))
    calls: list[dict] = []

    def spawn(cmd, *, cwd, log_path, env):
        calls.append({"cmd": list(cmd), "cwd": str(cwd)})
        return 42424

    result = ka.run_once(
        lease_file=str(lease),
        state_dir=str(tmp / "watch" / "state"),
        root=str(ROOT),
        log_path=str(tmp / "watch" / "controller.log"),
        now=T0,
        processes=[],
        spawn=spawn,
        terminate=lambda pid, **kw: True,
    )
    assert result["action"] == "launched" and len(calls) == 1
    cmd = calls[0]["cmd"]
    assert cmd[cmd.index("--lease-file") + 1] == str(lease)
    assert cmd[cmd.index("--state-dir") + 1] == str(tmp / "watch" / "state")
    assert cmd[-3:] == ["run", "--interval", "60"]
    return {"action": result["action"], "lease_arg": str(lease)}


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="kaggle-verify6-") as raw:
        tmp = Path(raw)
        record = tmp / "cli-record.jsonl"
        mode = tmp / "cli-mode"
        mode.write_text("ok")
        fake = tmp / "kaggle"
        fake.write_text(FAKE_CLI)
        fake.chmod(0o755)
        os.environ["SMOKE_CLI_RECORD"] = str(record)
        os.environ["SMOKE_CLI_MODE"] = str(mode)
        os.environ["SURVIVAL_LOG_PATH"] = str(tmp / "survival.jsonl")
        os.environ["COLAB_LAB_SENTINEL_STATE"] = str(tmp / "sentinel.json")
        ctrl = _controller(tmp, fake)

        # 先造一台 live。
        snap0, _ = _capture(lambda: ctrl.reconcile(now=T0))
        assert snap0["started"] == 1 and _pushes(record) == 1
        rec = ctrl.store.all()[0]

        # A. 0→1 不被 attempts=0 的 successor_next_at 挡住。
        ctrl._retire(ctrl.store.get(rec["id"]), "session_max", T0 + 1, lost=True)
        stale = ctrl.store.get(rec["id"])
        assert stale["successor_needed"] is True
        stale["successor_next_at"] = int(T0 + H)
        ctrl.store.upsert(stale)
        pushes0 = _pushes(record)
        snap_a, _ = _capture(lambda: ctrl.reconcile(now=T0 + 60))
        live_a = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
        assert snap_a["started"] == 1 and len(live_a) == 1
        assert _pushes(record) == pushes0 + 1
        rec_a = live_a[0]

        # B. push 失败后：同 tick 不二次 push，退避窗口内不 push、不扣预算。
        ctrl._retire(ctrl.store.get(rec_a["id"]), "kernel_error", T0 + 61, lost=True)
        mode.write_text("fail")
        used0 = ctrl.budget.used("balsercamps", T0 + 120)
        pushes1 = _pushes(record)
        snap_b, err_b = _capture(lambda: ctrl.reconcile(now=T0 + 120))
        dead = ctrl.store.get(rec_a["id"])
        attempts = int(dead.get("successor_attempts") or 0)
        next_at = int(dead.get("successor_next_at") or 0)
        backoff = int(dead.get("successor_backoff_s") or 0)
        assert snap_b["started"] == 0
        assert attempts == 1 and backoff == ctrl.cfg.successor_backoff_s
        assert next_at == int(T0 + 120 + ctrl.cfg.successor_backoff_s)
        assert _pushes(record) == pushes1 + 1, "同一 tick 只能 push 一次"
        assert ctrl.budget.used("balsercamps", T0 + 120) == used0 + 1
        assert "successor_push_failed" in err_b
        used1 = ctrl.budget.used("balsercamps", T0 + 121)
        snap_b2, _ = _capture(lambda: ctrl.reconcile(now=T0 + 121))
        assert snap_b2["started"] == 0 and _pushes(record) == pushes1 + 1
        assert ctrl.budget.used("balsercamps", T0 + 121) == used1
        assert int(ctrl.store.get(rec_a["id"])["successor_attempts"]) == 1

        # C. autostart 把自定义 lease/state 路径传给控制器。
        auto = _autostart(tmp / "auto")
        print(
            "KAGGLE_VERIFY6 "
            f"cold_start_started={snap_a['started']} "
            f"push_fail_attempts={attempts} backoff_s={backoff} "
            f"same_tick_pushes=1 window_pushes=0 "
            f"autostart_action={auto['action']} lease_arg_passed=True"
        )
        print("SMOKE RC=0")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
