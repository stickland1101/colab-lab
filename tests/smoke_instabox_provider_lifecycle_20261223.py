#!/usr/bin/env python3
"""InstaBox provider 生命周期 dry 路径真冒烟。

真实执行（不是 pytest）：
1. 以子进程真启动 ``harness/instabox_provider.py``，无控制器时必须 fail-closed
   （rc=2），证明启动门不是文档；
2. 对 8075 provider 载荷发真 HTTP 探针；载荷不存在时如实记录不可达；
3. 用真 ``ProviderLifecycle`` 状态机 + 临时 store 跑 dry 路径（本地 Kaggle
   控制器公开面替身，无云调用、无凭据解析），必须走到 active，且 bootstrap
   摘要里的 claim/register backend 是 instabox。

dry 路径不是真 InstaBox lane；8075/凭据/真流量不因此变成 PASS。
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import instabox_provider as ib  # noqa: E402
import provider_lifecycle as pl  # noqa: E402
import providers as prov  # noqa: E402


class DryKaggleController:
    """Kaggle 控制器公开面替身：reconcile/snapshot/store.get/stop_lease。"""

    def __init__(self) -> None:
        self.rows: dict[str, dict] = {}

    def reconcile(self) -> None:
        self.rows.setdefault(
            "dry-1",
            {
                "id": "dry-1",
                "backend": "instabox",
                "status": "active",
                "endpoint": "dry://instabox/dry-1",
                "account": "dry",
            },
        )

    def snapshot(self) -> dict:
        return {"leases": list(self.rows.values())}

    def get(self, lease_id: str):
        return self.rows.get(lease_id)

    def stop_lease(self, lease_id: str) -> dict:
        row = self.rows.pop(lease_id, None)
        return {"stopped": bool(row)}


def main() -> int:
    # 1) 真进程启动：无控制器 -> fail-closed rc=2
    proc = subprocess.run(
        [sys.executable, str(ROOT / "harness" / "instabox_provider.py")],
        cwd=str(ROOT),
        text=True,
        capture_output=True,
        timeout=60,
    )
    doc = json.loads(proc.stdout.strip().splitlines()[-1]) if proc.stdout.strip() else {}
    print(f"CLI_START rc={proc.returncode} started={doc.get('start')!r}")
    print(f"CLI_START_ERROR {doc.get('start_error', '')}")
    if proc.returncode != 2 or "fail-closed" not in str(doc.get("start_error", "")):
        print("CLI_START=FAIL")
        return 1

    # 2) 8075 真探针（载荷不在时明确不可达，不伪装健康）
    probe_provider = ib.InstaBoxProvider()
    try:
        payload = probe_provider.probe_payload()
        print(f"PAYLOAD_8075=REACHABLE {json.dumps(payload, sort_keys=True)}")
    except prov.ProviderError as exc:
        print(f"PAYLOAD_8075=UNREACHABLE {exc}")

    # 3) 真生命周期状态机 dry 路径
    with tempfile.TemporaryDirectory(prefix="instabox-smoke-") as tmp:
        controller = DryKaggleController()
        provider = ib.InstaBoxProvider(controller=controller, dry_run=True)
        started = provider.start()
        lifecycle = pl.ProviderLifecycle(provider, Path(tmp) / "lifecycle.json")
        rec = lifecycle.onboard(
            prov.ProvisionSpec(provider="instabox", name="instabox"),
            token_delivery=prov.TOKEN_NONCE_CLAIM,
            claim_url="https://code.stickland.top/v1/claim",
            nonce="smoke-nonce-not-a-credential",
        )
        summary = rec.get("bootstrap_summary") or {}
        line = {
            "state": rec.get("state"),
            "instance": rec.get("instance", {}).get("id"),
            "backend": summary.get("backend"),
            "claim_backend": summary.get("claim_backend"),
            "register_url": summary.get("register_url"),
            "serve_connect": summary.get("serve_connect"),
            "cred_ref": summary.get("cred_ref"),
            "credential_resolved": summary.get("credential_resolved"),
            "health": (rec.get("gates") or {}).get(pl.GATE_HEALTH),
            "pause_migration": (rec.get("gates") or {}).get(pl.GATE_PAUSE_MIGRATION),
        }
        print("LIFECYCLE_DRY " + json.dumps(line, ensure_ascii=False, sort_keys=True))
        print(f"PROVIDER_START started={started.get('started')} payload={started.get('payload')}")
        ok = (
            rec.get("state") == pl.STATE_ACTIVE
            and summary.get("claim_backend") == "instabox"
            and str(summary.get("register_url", "")).endswith("/register-instabox")
            and summary.get("cred_ref") == "cred://cloud/instabox"
            and summary.get("credential_resolved") is False
        )
    print(f"SMOKE={'OK' if ok else 'FAIL'}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
