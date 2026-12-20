#!/usr/bin/env python3
"""Smoke: 普通 successor push 失败必须累计 attempts 并退避。

真跑 ``KaggleLeaseController.reconcile`` + 真 ``CliKaggleApi`` 子进程调用链；
只有最外层 ``kaggle`` 可执行文件是桩（不联网、不读真实 token）。桩在
``SMOKE_CLI_MODE=fail`` 时拒绝 push，用于复现失败路径。

断言：
  * push 失败后 ``successor_attempts`` +1、``successor_next_at`` 落入退避窗口；
  * 退避窗口内再 reconcile 不会再次调用 kaggle push（不再烧 starts 预算）；
  * 窗口到期且桩恢复后，接班成功并产生 live successor。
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
    if len(argv) != 4 or argv[2] != "-p":
        raise SystemExit(2)
    workdir = Path(argv[3])
    if not (workdir / "script.py").is_file() or not (workdir / "kernel-metadata.json").is_file():
        raise SystemExit(3)
    doc = json.loads((workdir / "kernel-metadata.json").read_text())
    if doc.get("code_file") != "script.py" or str(doc.get("id", "")).count("/") != 1:
        raise SystemExit(4)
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
    rows = [json.loads(line) for line in record.read_text().splitlines()]
    return sum(1 for row in rows if row["argv"][:2] == ["kernels", "push"])


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="successor-push-backoff-") as raw:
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

        snap1, _err1 = _capture(lambda: ctrl.reconcile(now=T0))
        assert snap1["started"] == 1
        rec = ctrl.store.all()[0]
        assert _pushes(record) == 1

        # 前代退役 → successor 需要 push；桩强制拒绝。
        ctrl._retire(ctrl.store.get(rec["id"]), "queue_timeout", T0 + 1, lost=True)
        mode.write_text("fail")
        now_fail = T0 + H
        snap2, err2 = _capture(lambda: ctrl.reconcile(now=now_fail))
        pred = ctrl.store.get(rec["id"])
        attempts = int(pred.get("successor_attempts") or 0)
        next_at = int(pred.get("successor_next_at") or 0)
        backoff = int(pred.get("successor_backoff_s") or 0)
        assert snap2["started"] == 0 and pred["successor_needed"] is True
        assert attempts == 1 and backoff == ctrl.cfg.successor_backoff_s
        assert next_at == int(now_fail + ctrl.cfg.successor_backoff_s)
        pushes_after_fail = _pushes(record)
        assert pushes_after_fail == 2
        assert "successor_push_failed" in err2

        # 退避窗口内：不再 push，也不再扣 starts 预算。
        used = ctrl.budget.used("balsercamps", now_fail + 1)
        snap3, _err3 = _capture(lambda: ctrl.reconcile(now=now_fail + 1))
        assert snap3["started"] == 0
        assert _pushes(record) == pushes_after_fail
        assert ctrl.budget.used("balsercamps", now_fail + 1) == used
        assert int(ctrl.store.get(rec["id"]).get("successor_attempts") or 0) == 1

        # 窗口到期 + 桩恢复：接班成功。
        mode.write_text("ok")
        snap4, _err4 = _capture(lambda: ctrl.reconcile(now=next_at))
        pred = ctrl.store.get(rec["id"])
        assert snap4["started"] == 1 and pred["successor_needed"] is False
        assert pred.get("successor_ref")
        live = [r for r in ctrl.store.all() if r["status"] in kl.LIVE_STATUSES]
        assert len(live) == 1 and live[0]["id"] == pred["successor_ref"]

        print(
            "SUCCESSOR_PUSH_BACKOFF "
            f"attempts={attempts} backoff_s={backoff} next_in_s={next_at - int(now_fail)} "
            f"pushes_after_fail={pushes_after_fail} window_pushes=0 "
            f"retry_started={snap4['started']} successor_live={len(live)}"
        )
        print("SMOKE RC=0")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
