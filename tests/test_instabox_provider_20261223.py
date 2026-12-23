#!/usr/bin/env python3
"""InstaBox leased provider 最小接线回归。

覆盖：Kaggle 模式单点、cred:// 引用不回显裸 key、bootstrap claim/register
backend=instabox、无控制器/无载荷时 fail-closed、dry 生命周期走到 active。
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "harness"))

import instabox_provider as ib  # noqa: E402
import provider_bootstrap as pb  # noqa: E402
import provider_lifecycle as pl  # noqa: E402
import providers as prov  # noqa: E402


def _instance() -> prov.Instance:
    return prov.Instance(
        id="ib-1",
        provider="instabox",
        kind=prov.KIND_LEASED,
        profile=prov.PROFILE_KERNEL_BLOCKING,
        name="instabox",
    )


class DryKaggleController:
    """Kaggle 控制器公开面替身：reconcile/snapshot/store.get，无云调用。"""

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


def test_constants_are_single_source() -> None:
    assert ib.NAME == "instabox"
    assert ib.MODE_KAGGLE == "kaggle"
    assert ib.BACKEND == "instabox"
    assert ib.CRED_REF == "cred://cloud/instabox"
    assert pb.register_url("instabox").endswith("/register-instabox")


def test_public_config_has_reference_not_secret() -> None:
    doc = ib.InstaBoxProvider().public_config()
    assert doc["mode"] == "kaggle"
    assert doc["backend"] == "instabox"
    assert doc["cred_ref"] == "cred://cloud/instabox"
    assert doc["credential_resolved"] is False
    assert "token" not in repr(doc).lower()
    assert "key" not in repr(doc).lower()


def test_non_kaggle_mode_rejected_without_echo() -> None:
    with pytest.raises(prov.ProviderError) as exc:
        ib.InstaBoxProvider(mode="colab")
    assert "colab" not in str(exc.value)


def test_backend_must_be_instabox() -> None:
    with pytest.raises(prov.ProviderError):
        ib.InstaBoxProvider(backend="kaggle")


def test_raw_key_is_rejected_and_never_echoed() -> None:
    secret = "sk-live-DO-NOT-LEAK-123"
    with pytest.raises(prov.ProviderError) as exc:
        ib.InstaBoxProvider(cred_ref=secret)
    assert secret not in str(exc.value)
    assert "cred://" in str(exc.value)


def test_bad_cred_entry_is_rejected_without_echo() -> None:
    with pytest.raises(prov.ProviderError) as exc:
        ib.InstaBoxProvider(cred_ref="cred://cloud/insta box")
    assert "insta box" not in str(exc.value)


def test_start_fails_closed_without_controller() -> None:
    with pytest.raises(prov.ProviderError) as exc:
        ib.InstaBoxProvider().start()
    assert "fail-closed" in str(exc.value)


def test_provision_fails_closed_without_controller() -> None:
    provider = ib.InstaBoxProvider()
    with pytest.raises(prov.ProviderError):
        provider.provision(prov.ProvisionSpec(provider="instabox"))


def test_health_without_controller_is_not_ok() -> None:
    health = ib.InstaBoxProvider().health(_instance())
    assert health.ok is False
    assert health.status == "fail-closed"


def test_start_dry_run_skips_payload_probe_but_needs_controller() -> None:
    provider = ib.InstaBoxProvider(controller=object(), dry_run=True)
    doc = provider.start()
    assert doc["started"] is True
    assert doc["payload"] == {"probed": False, "reason": "dry-run"}
    assert doc["credential_resolved"] is False


def test_bootstrap_registers_backend_instabox() -> None:
    provider = ib.InstaBoxProvider(controller=object())
    spec = provider.bootstrap_spec(
        _instance(), claim_url="https://code.stickland.top/v1/claim"
    )
    assert spec.provider == "instabox"
    assert spec.claim_backend == "instabox"
    assert spec.relay_url == pb.register_url("instabox")
    assert spec.profile == pb.PROFILE_KERNEL_BLOCKING
    argv = pb.build_serve_argv(spec)
    assert argv[argv.index("-connect") + 1] == pb.register_url("instabox")


def test_bootstrap_summary_reports_register_url() -> None:
    provider = ib.InstaBoxProvider(controller=object())
    out = provider.bootstrap(
        _instance(),
        token_delivery=prov.TOKEN_NONCE_CLAIM,
        claim_url="https://code.stickland.top/v1/claim",
        nonce="smoke-nonce-not-a-credential",
    )
    assert out["backend"] == "instabox"
    assert out["claim_backend"] == "instabox"
    assert out["register_url"].endswith("/register-instabox")
    assert out["serve_connect"].endswith("/register-instabox")
    assert out["cred_ref"] == "cred://cloud/instabox"


def test_bootstrap_nonce_claim_requires_claim_url() -> None:
    provider = ib.InstaBoxProvider(controller=object())
    with pytest.raises(prov.ProviderError):
        provider.bootstrap(_instance(), token_delivery=prov.TOKEN_NONCE_CLAIM)


def test_bootstrap_override_cannot_change_backend() -> None:
    provider = ib.InstaBoxProvider(controller=object())
    with pytest.raises(prov.ProviderError):
        provider.bootstrap_spec(
            _instance(),
            claim_url="https://code.stickland.top/v1/claim",
            overrides={"claim_backend": "kaggle"},
        )


def test_dry_lifecycle_reaches_active(tmp_path: Path) -> None:
    controller = DryKaggleController()
    provider = ib.InstaBoxProvider(controller=controller, dry_run=True)
    lifecycle = pl.ProviderLifecycle(provider, tmp_path / "lifecycle.json")
    rec = lifecycle.onboard(
        prov.ProvisionSpec(provider="instabox", name="instabox"),
        token_delivery=prov.TOKEN_NONCE_CLAIM,
        claim_url="https://code.stickland.top/v1/claim",
        nonce="smoke-nonce-not-a-credential",
    )
    assert rec["state"] == pl.STATE_ACTIVE
    assert rec["bootstrap_summary"]["backend"] == "instabox"
    assert rec["bootstrap_summary"]["register_url"].endswith("/register-instabox")
    assert rec["gates"][pl.GATE_HEALTH]["ok"] is True
    assert rec["gates"][pl.GATE_PAUSE_MIGRATION]["ok"] is None
