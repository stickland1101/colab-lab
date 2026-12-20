#!/usr/bin/env python3
"""KAGGLE-VERIFY5：真控制器轮次矩阵 + 首台 push 先失败验收。

只读边界（禁真烧 starts 预算）：
  * 最外层 ``kaggle`` 可执行文件是校验桩，其余 ``CliKaggleApi`` / ``KernelBuilder`` /
    ``KaggleLeaseController.reconcile`` 全部为真实代码路径；
  * 预算、租约、存活日志全部落在临时目录，不读写生产状态；
  * 不读取真实 token（账号配置的 token_file 被临时文件覆盖），不联网。

验收项（当前 beta 上最后一项预期为红）：
  A. 生产账号配置冷启动一轮：首台 push=1，随后同账号第二槽被整形挡住。
  B. 全 lost 且 successor_next_at 已到：首台 push=1。
  C. 全 lost、successor_next_at 在未来、预算充足：首台 push 仍须 >=1。
     —— 当前 beta 为 0，因为 _start_successors 在 _stagger_gate 之前就按
        successor_next_at 跳过，而 _ensure_pool 又整账号让路。
  D. 预算耗尽：push=0 且决策行点名 budget_exhausted（预期行为，作对照）。
  E. token 文件缺失：push=0 且失败已扣预算（既有语义，作对照）。
  F. autostart 以自定义 lease 文件启动控制器时，spawn 的命令必须带同一路径。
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
ACCOUNTS_FILE = ROOT / "harness" / "kaggle-accounts.json"

FAKE_CLI = r'''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
argv = sys.argv[1:]
record_path = Path(os.environ["SMOKE_CLI_RECORD"])
with record_path.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({"argv": argv}, sort_keys=True) + "\n")
if argv[:2] == ["kernels", "push"]:
    if len(argv) != 4 or argv[2] != "-p":
        print("unexpected push argv: " + repr(argv), file=sys.stderr)
        raise SystemExit(2)
    workdir = Path(argv[3])
    if not (workdir / "script.py").is_file() or not (workdir / "kernel-metadata.json").is_file():
        print("missing kernel files in " + str(workdir), file=sys.stderr)
        raise SystemExit(3)
    doc = json.loads((workdir / "kernel-metadata.json").read_text())
    if doc.get("code_file") != "script.py" or str(doc.get("id", "")).count("/") != 1:
        print("bad metadata: " + repr(doc), file=sys.stderr)
        raise SystemExit(4)
    print("SMOKE stub accepted " + doc["id"])
    raise SystemExit(0)
if argv[:2] == ["kernels", "delete"]:
    raise SystemExit(0)
if argv[:2] == ["kernels", "status"]:
    print("queued")
    raise SystemExit(0)
print("unexpected argv: " + repr(argv), file=sys.stderr)
raise SystemExit(2)
'''


class _Issuer:
    def issue(self, backend: str = "kaggle", ttl: int = 600) -> str:
        return "s" * 32


def _accounts(tmp: Path, *, token: bool = True):
    accounts = kl.load_accounts(ACCOUNTS_FILE)
    token_path = tmp / "token-smoke"
    if token:
        token_path.write_text("smoke-user:smoke-key-not-real\n")
        token_path.chmod(0o600)
    for account in accounts:
        if account.enabled:
            account.token_file = str(token_path)
    return accounts


def _controller(tmp: Path, fake: Path, *, token: bool = True, max_starts: int = 10):
    accounts = _accounts(tmp, token=token)
    cfg = kl.load_lease_config(
        ACCOUNTS_FILE,
        accounts_file=str(ACCOUNTS_FILE),
        state_dir=str(tmp / "state"),
        state_file=str(tmp / "lease.json"),
        claim_url="http://127.0.0.1:1/v1/executor/claim",
        nonce_channel="env",
    )
    return kl.KaggleLeaseController(
        cfg,
        accounts,
        api=kl.CliKaggleApi(bin=str(fake)),
        store=kl.LeaseStore(tmp / "state.json"),
        budget=kl.StartBudget(tmp / "budget.json", max_starts),
        claimer=_Issuer(),
        channel=kl.KernelNonceChannel("env"),
        builder=kl.KernelBuilder(cfg.bootstrap_path, root=tmp / "kernels"),
        now=lambda: T0,
        sleep=lambda _s: None,
    )


def _lost_record(now: float, *, slot: int = 0, next_at: float = 0,
                 successor_needed: bool = True) -> dict:
    pushed_at = now - 3600
    rid = f"smoke-user/bridge-kaggle-balsercamps-{slot}-20270115T0000{slot:02d}"
    return {
        "id": rid,
        "backend": f"smoke-user-bridge-kaggle-balsercamps-{slot}",
        "account": "balsercamps",
        "slot": slot,
        "kernel_slug": f"bridge-kaggle-balsercamps-{slot}-20270115T0000{slot:02d}",
        "ref": rid,
        "status": "lost",
        "role": "active",
        "accelerator": "CPU",
        "endpoint": "",
        "created": pushed_at,
        "pushed_at": pushed_at,
        "started_at": 0,
        "activated_at": 0,
        "started": pushed_at,
        "finished": now - 60,
        "reclaimed_at": 0,
        "reclaim_reason": "",
        "updated": now - 60,
        "expires_at": int(pushed_at + 12 * H),
        "drain_at": int(pushed_at + 11 * H),
        "draining": False,
        "draining_since": 0,
        "degraded": False,
        "probe_failures": 0,
        "status_error_since": 0,
        "last_probe_at": now - 60,
        "last_status": "error",
        "last_error": "queue_timeout",
        "lost_reason": "queue_timeout",
        "successor_needed": successor_needed,
        "successor_attempts": 0,
        "successor_next_at": int(next_at),
        "predecessor": "",
        "nonce_dataset": "",
        "nonce_dataset_deleted_at": 0,
        "dataset_ready_wait_s": 0,
        "dataset_settle_wait_s": 0,
        "provider": "kaggle",
        "generation": 1,
    }


def _round(tmp: Path, fake: Path, *, seed=(), burn: int = 0, token: bool = True):
    os.environ["SMOKE_CLI_RECORD"] = str(tmp / "cli-record.jsonl")
    os.environ["SURVIVAL_LOG_PATH"] = str(tmp / "survival.jsonl")
    os.environ["COLAB_LAB_SENTINEL_STATE"] = str(tmp / "sentinel.json")
    ctrl = _controller(tmp, fake, token=token)
    for _ in range(burn):
        ctrl.budget.consume("balsercamps", T0, 10)
    for rec in seed:
        ctrl.store.upsert(rec)
    buf = io.StringIO()
    with contextlib.redirect_stderr(buf):
        snap = ctrl.reconcile(now=T0)
    record = tmp / "cli-record.jsonl"
    rows = [json.loads(x) for x in record.read_text().splitlines()] if record.exists() else []
    pushes = sum(1 for r in rows if r["argv"][:2] == ["kernels", "push"])
    decisions = [line.split("] ", 1)[-1] for line in buf.getvalue().splitlines()
                 if "kaggle_decision" in line]
    return ctrl, snap, pushes, decisions


def _case(label: str, fn) -> bool:
    with tempfile.TemporaryDirectory(prefix="verify5-", dir=os.environ.get("TMPDIR")) as raw:
        tmp = Path(raw)
        fake = tmp / "kaggle"
        fake.write_text(FAKE_CLI)
        fake.chmod(0o755)
        ok, detail = fn(tmp, fake)
    print(f"{label}: {'PASS' if ok else 'FAIL'} {detail}")
    return ok


def case_cold_start(tmp, fake):
    ctrl, snap, pushes, decisions = _round(tmp, fake)
    account = ctrl.accounts[0]
    allowed, gate = ctrl._stagger_gate(account, 1, T0, ctrl.store.all())
    ok = (
        snap["started"] == 1
        and pushes == 1
        and not allowed
        and gate.get("reason") in {"phase_pace", "min_push_gap"}
    )
    return ok, (
        f"started={snap['started']} pushes={pushes} "
        f"second_gate={gate.get('reason')} | {decisions[-1] if decisions else ''}"
    )


def case_all_lost_due(tmp, fake):
    _, snap, pushes, decisions = _round(tmp, fake, seed=[_lost_record(T0)])
    return (snap["started"] == 1 and pushes == 1), (
        f"started={snap['started']} pushes={pushes} | {decisions[-1] if decisions else ''}"
    )


def case_all_lost_backoff(tmp, fake):
    ctrl, snap, pushes, decisions = _round(
        tmp, fake, seed=[_lost_record(T0, next_at=T0 + 4 * H)]
    )
    allowed, gate = ctrl._stagger_gate(ctrl.accounts[0], 0, T0, ctrl.store.all())
    ok = pushes >= 1
    return ok, (
        f"started={snap['started']} pushes={pushes} expected>=1 "
        f"gate_allowed={allowed} gate_reason={gate.get('reason')} "
        f"| {decisions[-1] if decisions else ''}"
    )


def case_budget_exhausted(tmp, fake):
    _, snap, pushes, decisions = _round(tmp, fake, seed=[_lost_record(T0)], burn=10)
    decision = decisions[-1] if decisions else ""
    return (pushes == 0 and "reason=budget_exhausted" in decision), (
        f"started={snap['started']} pushes={pushes} | {decision}"
    )


def case_push_failure(tmp, fake):
    ctrl, snap, pushes, decisions = _round(tmp, fake, seed=[_lost_record(T0)], token=False)
    decision = decisions[-1] if decisions else ""
    left = ctrl.budget.remaining("balsercamps", T0, 10)
    return (pushes == 0 and left == 9 and "result=failed" in decision), (
        f"started={snap['started']} pushes={pushes} budget_left={left} | {decision}"
    )


def case_autostart_lease(tmp, fake):
    lease = tmp / "custom-lease.json"
    lease.write_text(json.dumps({"version": 1, "updated": 0, "leases": []}))
    captured: list[list[str]] = []

    def spawn(cmd, *, cwd, log_path, env):
        captured.append(list(cmd))
        return 4242

    buf = io.StringIO()
    with contextlib.redirect_stderr(buf):
        res = ka.run_once(
            lease_file=str(lease),
            state_dir=str(tmp / "autostart-state"),
            root=str(ROOT),
            log_path=str(tmp / "autostart.log"),
            now=T0,
            processes=[],
            spawn=spawn,
            alert_interval_s=0,
        )
    cmd = captured[0] if captured else []
    present = any(str(lease) == part for part in cmd)
    return (res.get("action") == "launched" and present), (
        f"action={res.get('action')} lease_arg_present={present} cmd={' '.join(cmd)}"
    )


def main() -> int:
    results = [
        _case("A cold_start_prod_accounts", case_cold_start),
        _case("B all_lost_successor_due", case_all_lost_due),
        _case("C all_lost_successor_backoff", case_all_lost_backoff),
        _case("D budget_exhausted", case_budget_exhausted),
        _case("E push_failure_missing_token", case_push_failure),
        _case("F autostart_lease_file_propagation", case_autostart_lease),
    ]
    rc = 0 if all(results) else 1
    print(f"SUMMARY pass={sum(results)}/{len(results)} SMOKE_RC={rc}")
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
